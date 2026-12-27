use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use apache_avro::{Schema as AvroSchema, Writer as AvroWriter};
use arrow::array::{
    ArrayRef, Decimal128Array, Float32Array, Int8Array, Int16Array, Int32Array, Int32Builder,
    Int64Array, ListArray, MapBuilder, StringArray, StringBuilder, StructArray,
    TimestampMillisecondArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow::datatypes::{DataType, Field, Float32Type, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Utc};
use clyote_core::commit::{CommitError, StagedListing};
use clyote_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, Mode, RecordSink,
    SecretPort, SecretValue, SelectedStreamDescriptor,
};
use clyote_core::mapping::value_forms::{NumberColumn, NumberColumns, ValueForms};
use orc_rust::arrow_writer::ArrowWriterBuilder as OrcWriterBuilder;
use serde_json::{Map, Value, json};
use zip::ZipWriter;
use zip::write::SimpleFileOptions;

use super::*;

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

struct UnusedHttp;
impl HttpPort for UnusedHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

struct UnusedSecrets;
impl SecretPort for UnusedSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

/// Sink that declines Arrow `typed_page` so the source exercises JSON `owned_page` fallback.
#[derive(Default)]
struct JsonOnlySink {
    records: BTreeMap<usize, Vec<Value>>,
}

impl RecordSink for JsonOnlySink {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.records
            .entry(stream)
            .or_default()
            .extend(records.iter().cloned());
        Ok(())
    }

    fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
        self.records.entry(stream).or_default().extend(records);
        Ok(())
    }
}

type MemObjects = (BTreeMap<String, (u64, Vec<u8>)>, u64);

#[derive(Clone, Default)]
struct MemStore {
    objects: Arc<Mutex<MemObjects>>,
    /// Lists every object twice, as a store that reports one object under two aliases does.
    list_twice: bool,
}

impl MemStore {
    fn put(&self, name: &str, bytes: Vec<u8>) {
        let mut guard = self.objects.lock().unwrap();
        guard.1 += 1;
        let generation = guard.1;
        guard.0.insert(name.to_owned(), (generation, bytes));
    }
}

impl SourceObjectStore for MemStore {
    fn list(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        let now = DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let guard = self.objects.lock().unwrap();
        let listed: Vec<StagedListing> = guard
            .0
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (generation, bytes))| StagedListing {
                path: k.clone(),
                generation: *generation,
                updated_at: now,
                bytes: bytes.len() as u64,
            })
            .collect();
        let listed = if self.list_twice {
            listed.iter().cloned().chain(listed.clone()).collect()
        } else {
            listed
        };
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        Ok(listed)
    }

    fn read_generation(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        let guard = self.objects.lock().unwrap();
        match guard.0.get(name) {
            Some((current, bytes)) if *current == generation => {
                if bytes.len() > max_bytes {
                    return Err(CommitError::ViewMaterializationLimitExceeded);
                }
                Ok(Some(bytes.clone()))
            }
            _ => Ok(None),
        }
    }
}

fn default_limits() -> Limits {
    Limits {
        records: 10_000,
        total_bytes: 16 << 20,
        ..Limits::default()
    }
}

/// The plan of a run, as the dispatcher asks it which forms the columns take.
struct Plan {
    forms: ValueForms,
    open: StoreOpener,
}

impl SourceAdapter for Plan {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn record_shape(&self) -> clyote_core::sources::RecordShape {
        clyote_core::sources::RecordShape::Document
    }

    fn value_forms(&self, _stream_index: usize) -> ValueForms {
        self.forms.clone()
    }

    fn execute(&self, context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        execute(&self.open, context)
    }
}

fn execute_mem(
    document: &Value,
    store: &MemStore,
    mode: Mode,
) -> Result<(JsonOnlySink, ExecutionOutcome), ExecutionError> {
    execute_mem_with_forms(document, store, mode, every_number())
}

/// The forms of a run with no destination.
fn every_number() -> ValueForms {
    ValueForms {
        numbers: NumberColumns::All,
        ..ValueForms::default()
    }
}

fn execute_mem_with_forms(
    document: &Value,
    store: &MemStore,
    mode: Mode,
    forms: ValueForms,
) -> Result<(JsonOnlySink, ExecutionOutcome), ExecutionError> {
    let plan = compile_document(document, &["gs"]).expect("document should compile");
    let store_clone = store.clone();
    let open: StoreOpener = Arc::new(move |_scheme, _bucket| {
        Ok(Box::new(store_clone.clone()) as Box<dyn SourceObjectStore>)
    });
    let selected: Vec<SelectedStreamDescriptor> = plan
        .streams
        .iter()
        .enumerate()
        .map(|(idx, s)| SelectedStreamDescriptor {
            source_index: idx,
            stream_key: format!("[null,\"{}\"]", s.name),
            source_mode: SyncMode::FullRefresh,
            primary_key_paths: s.primary_key.clone(),
            cursor_field: None,
        })
        .collect();
    let limits = default_limits();
    let mut sink = JsonOnlySink::default();
    let built_in = Plan { forms, open };
    let outcome = clyote_core::sources::execute_selected(
        &built_in,
        SOURCE_TYPE,
        SourceRunContext {
            config: &Map::new(),
            secret_references: &BTreeMap::new(),
            selected_streams: selected,
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode,
            allow_incremental: false,
            pins: &BTreeMap::new(),
            http: &mut UnusedHttp,
            secrets: &mut UnusedSecrets,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        },
    )?;
    Ok((sink, outcome))
}

fn build_xlsx_bytes() -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut buf);
        let opts = SimpleFileOptions::default();

        zip.start_file("xl/workbook.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets>
    <sheet name="Summary" sheetId="1" r:id="rId1"/>
    <sheet name="Orders" sheetId="2" r:id="rId2"/>
  </sheets>
</workbook>"#,
        )
        .unwrap();

        zip.start_file("xl/_rels/workbook.xml.rels", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
  <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>
</Relationships>"#,
        )
        .unwrap();

        zip.start_file("xl/sharedStrings.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <si><t>order_id</t></si>
  <si><t>customer</t></si>
  <si><t>order_date</t></si>
  <si><t>paid</t></si>
  <si><t>Alice</t></si>
  <si><t>Bob &amp; Co</t></si>
  <si><t>metric</t></si>
  <si><t>total</t></si>
</sst>"#,
        )
        .unwrap();

        zip.start_file("xl/styles.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <cellXfs count="2">
    <xf numFmtId="0"/>
    <xf numFmtId="14"/>
  </cellXfs>
</styleSheet>"#,
        )
        .unwrap();

        // Sheet 1: Summary
        zip.start_file("xl/worksheets/sheet1.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1"><c r="A1" t="s"><v>6</v></c><c r="B1" t="s"><v>7</v></c></row>
    <row r="2"><c r="A2" t="inlineStr"><is><t>revenue</t></is></c><c r="B2"><v>420</v></c></row>
  </sheetData>
</worksheet>"#,
        )
        .unwrap();

        // Sheet 2: Orders (serial 46023 = 2026-01-01)
        zip.start_file("xl/worksheets/sheet2.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1">
      <c r="A1" t="s"><v>0</v></c>
      <c r="B1" t="s"><v>1</v></c>
      <c r="C1" t="s"><v>2</v></c>
      <c r="D1" t="s"><v>3</v></c>
    </row>
    <row r="2">
      <c r="A2"><v>101</v></c>
      <c r="B2" t="s"><v>4</v></c>
      <c r="C2" s="1"><v>46023</v></c>
      <c r="D2" t="b"><v>1</v></c>
    </row>
    <row r="3">
      <c r="A3"><v>102</v></c>
      <c r="B3" t="s"><v>5</v></c>
      <c r="D3" t="b"><v>0</v></c>
    </row>
  </sheetData>
</worksheet>"#,
        )
        .unwrap();

        zip.finish().unwrap();
    }
    buf.into_inner()
}

#[test]
fn csv_reads_with_bom_delimiter_and_json_fallback() {
    let store = MemStore::default();
    let csv_bytes = "\u{feff}id;name;active;score\n1;Alice;true;9.5\n2;Bob;false;\n";
    store.put("exports/users/part-01.csv", csv_bytes.as_bytes().to_vec());

    let doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "csv",
        "delimiter": ";",
        "streams": [
            {"name": "users", "path": "gs://raw/exports/users/"}
        ]
    });

    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("csv read");
    let rows = &sink.records[&0];
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], json!(1));
    assert_eq!(rows[0]["name"], json!("Alice"));
    assert_eq!(rows[0]["active"], json!(true));
    assert_eq!(rows[0]["score"], json!(9.5));
    assert_eq!(rows[1]["id"], json!(2));
    assert_eq!(rows[1]["score"], Value::Null);
}

#[test]
fn csv_declared_columns_enforce_projection_and_non_null() {
    let store = MemStore::default();
    store.put(
        "exports/users/part-01.csv",
        b"id,name,extra\n1,Alice,ignored\n2,Bob,ignored\n".to_vec(),
    );

    let doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "csv",
        "streams": [{
            "name": "users",
            "path": "gs://raw/exports/users/",
            "columns": [
                {"name": "name", "type": "string", "nullable": false},
                {"name": "id", "type": "integer", "nullable": false}
            ]
        }]
    });

    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("declared csv read");
    let rows = &sink.records[&0];
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], json!({"name": "Alice", "id": 1}));
    assert!(rows[0].get("extra").is_none());
}

#[test]
fn json_and_jsonl_read_records() {
    let store = MemStore::default();
    store.put(
        "exports/events/a.json",
        br#"[{"id": 1, "tags": ["a", "b"]}, {"id": 2, "extra": "ok"}]"#.to_vec(),
    );
    store.put(
        "exports/logs/b.ndjson",
        b"{\"seq\": 10, \"msg\": \"hi\"}\n\n{\"seq\": 11, \"msg\": \"bye\"}\n".to_vec(),
    );

    let json_doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "json",
        "streams": [{"name": "events", "path": "gs://raw/exports/events/"}]
    });
    let (sink, _) = execute_mem(&json_doc, &store, Mode::Extract).expect("json read");
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["id"], json!(1));
    assert_eq!(sink.records[&0][1]["extra"], json!("ok"));

    let jsonl_doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "jsonl",
        "streams": [{"name": "logs", "path": "gs://raw/exports/logs/"}]
    });
    let (sink, _) = execute_mem(&jsonl_doc, &store, Mode::Extract).expect("jsonl read");
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["seq"], json!(10));
    assert_eq!(sink.records[&0][1]["msg"], json!("bye"));
}

#[test]
fn avro_ocf_reads_records() {
    let raw_schema = r#"
    {
        "type": "record",
        "name": "order",
        "fields": [
            {"name": "id", "type": "long"},
            {"name": "customer", "type": "string"}
        ]
    }"#;
    let schema = AvroSchema::parse_str(raw_schema).unwrap();
    let mut writer = AvroWriter::new(&schema, Vec::new()).unwrap();
    let mut r1 = apache_avro::types::Record::new(&schema).unwrap();
    r1.put("id", 7_i64);
    r1.put("customer", "Acme");
    writer.append_value(r1).unwrap();
    let mut r2 = apache_avro::types::Record::new(&schema).unwrap();
    r2.put("id", 8_i64);
    r2.put("customer", "Globex");
    writer.append_value(r2).unwrap();
    let bytes = writer.into_inner().unwrap();

    let store = MemStore::default();
    store.put("exports/orders/part.avro", bytes);

    let doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "avro",
        "streams": [{"name": "orders", "path": "gs://raw/exports/orders/"}]
    });
    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("avro read");
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["id"], json!(7));
    assert_eq!(sink.records[&0][1]["customer"], json!("Globex"));
}

#[test]
fn orc_reads_records() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![100, 200])),
            Arc::new(StringArray::from(vec![Some("alpha"), None])),
        ],
    )
    .unwrap();
    let mut buf = Vec::new();
    let mut writer = OrcWriterBuilder::new(&mut buf, schema).try_build().unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let store = MemStore::default();
    store.put("exports/items/part.orc", buf);

    let doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "orc",
        "streams": [{"name": "items", "path": "gs://raw/exports/items/"}]
    });
    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("orc read");
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["id"], json!(100));
    assert_eq!(sink.records[&0][0]["label"], json!("alpha"));
    assert_eq!(sink.records[&0][1]["label"], Value::Null);
}

#[test]
fn xlsx_reads_default_and_named_sheets_with_dates_and_sparse_cells() {
    let store = MemStore::default();
    store.put("exports/reports/q1.xlsx", build_xlsx_bytes());

    // Default (first sheet: Summary)
    let summary_doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "xlsx",
        "streams": [{"name": "summary", "path": "gs://raw/exports/reports/"}]
    });
    let (sink, _) = execute_mem(&summary_doc, &store, Mode::Extract).expect("xlsx summary");
    assert_eq!(sink.records[&0].len(), 1);
    assert_eq!(sink.records[&0][0]["metric"], json!("revenue"));
    assert_eq!(sink.records[&0][0]["total"], json!(420));

    // Named sheet: Orders (shared strings, XML entity unescaping, Excel date serial, sparse row)
    let orders_doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "xlsx",
        "sheet": "Orders",
        "streams": [{"name": "orders", "path": "gs://raw/exports/reports/"}]
    });
    let (sink, _) = execute_mem(&orders_doc, &store, Mode::Extract).expect("xlsx orders");
    let rows = &sink.records[&0];
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["order_id"], json!(101));
    assert_eq!(rows[0]["customer"], json!("Alice"));
    assert_eq!(rows[0]["order_date"], json!("2026-01-01"));
    assert_eq!(rows[0]["paid"], json!(true));
    assert_eq!(rows[1]["order_id"], json!(102));
    assert_eq!(rows[1]["customer"], json!("Bob & Co"));
    assert_eq!(rows[1]["order_date"], Value::Null);
    assert_eq!(rows[1]["paid"], json!(false));
}

#[test]
fn discover_mode_emits_schema_without_records() {
    let store = MemStore::default();
    store.put("exports/reports/q1.xlsx", build_xlsx_bytes());

    let doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "xlsx",
        "sheet": "Orders",
        "streams": [{"name": "orders", "path": "gs://raw/exports/reports/"}]
    });
    let (sink, outcome) = execute_mem(&doc, &store, Mode::Discover).expect("discover");
    assert!(!sink.records.contains_key(&0));
    let schema = &outcome.discovered_schemas[&0];
    assert_eq!(
        schema["properties"]["order_id"]["type"],
        json!(["integer", "null"])
    );
    assert_eq!(
        schema["properties"]["paid"]["type"],
        json!(["boolean", "null"])
    );
}

#[test]
fn local_directory_source_store_reads_file_uris_and_blocks_symlink_escape() {
    let root = std::env::temp_dir().join(format!("clyote-files-local-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("inbox");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::write(data_dir.join("sheet.xlsx"), build_xlsx_bytes()).unwrap();
    std::fs::write(data_dir.join("ignore.txt"), b"ignored").unwrap();

    // Outside file that should not be readable via symlink
    let outside = root.join("secret.xlsx");
    std::fs::write(&outside, build_xlsx_bytes()).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, data_dir.join("escape.xlsx")).unwrap();

    let uri = format!("file://{}/", data_dir.display());
    let doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "xlsx",
        "sheet": "Orders",
        "streams": [{"name": "orders", "path": uri}]
    });

    let plan = compile_document(&doc, &["file"]).expect("compile file uri");
    let open: StoreOpener = Arc::new(|scheme, _bucket| {
        assert_eq!(scheme, "file");
        Ok(Box::new(LocalDirectorySourceStore::new()) as Box<dyn SourceObjectStore>)
    });
    let limits = default_limits();
    let mut sink = JsonOnlySink::default();
    execute(
        &open,
        SourceRunContext {
            config: &Map::new(),
            secret_references: &BTreeMap::new(),
            selected_streams: vec![SelectedStreamDescriptor {
                source_index: 0,
                stream_key: "[null,\"orders\"]".into(),
                source_mode: SyncMode::FullRefresh,
                primary_key_paths: Vec::new(),
                cursor_field: None,
            }],
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: false,
            pins: &BTreeMap::new(),
            http: &mut UnusedHttp,
            secrets: &mut UnusedSecrets,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        },
    )
    .expect("execute local file");
    // Only sheet.xlsx was read (escape.xlsx skipped by confinement, ignore.txt wrong ext)
    assert_eq!(sink.records[&0].len(), 2);

    let _ = std::fs::remove_dir_all(&root);
}

/// A workbook with one worksheet whose `sheetData` content is `rows`.
fn xlsx_with_rows(rows: &str) -> Vec<u8> {
    xlsx_with_shared_strings(rows, &[])
}

/// A workbook with one worksheet and the shared strings its cells point at.
fn xlsx_with_shared_strings(rows: &str, shared: &[&str]) -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut buf);
        let opts = SimpleFileOptions::default();
        zip.start_file("xl/workbook.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="Data" sheetId="1" r:id="rId1"/></sheets>
</workbook>"#,
        )
        .unwrap();
        zip.start_file("xl/_rels/workbook.xml.rels", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>"#,
        )
        .unwrap();
        zip.start_file("xl/worksheets/sheet1.xml", opts).unwrap();
        zip.write_all(
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>{rows}</sheetData>
</worksheet>"#
            )
            .as_bytes(),
        )
        .unwrap();
        if !shared.is_empty() {
            zip.start_file("xl/sharedStrings.xml", opts).unwrap();
            let items: String = shared
                .iter()
                .map(|text| format!("<si><t>{text}</t></si>"))
                .collect();
            zip.write_all(format!("<sst>{items}</sst>").as_bytes())
                .unwrap();
        }
        zip.finish().unwrap();
    }
    buf.into_inner()
}

fn xlsx_document() -> Value {
    json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "xlsx",
        "streams": [{"name": "data", "path": "gs://raw/exports/wide/"}]
    })
}

const XLSX_HEADER: &str = r#"<row r="1"><c r="A1" t="inlineStr"><is><t>id</t></is></c><c r="B1" t="inlineStr"><is><t>name</t></is></c></row>"#;

#[test]
fn xlsx_refuses_a_value_beyond_the_header_width() {
    let store = MemStore::default();
    let rows = format!(
        r#"{XLSX_HEADER}<row r="2"><c r="A2"><v>1</v></c><c r="B2" t="inlineStr"><is><t>Ann</t></is></c><c r="C2" t="inlineStr"><is><t>stray</t></is></c></row>"#
    );
    store.put("exports/wide/a.xlsx", xlsx_with_rows(&rows));
    let error = execute_mem(&xlsx_document(), &store, Mode::Extract)
        .err()
        .expect("a value without a header column must stop the run");
    assert!(matches!(error, ExecutionError::SourceOriginMismatch));
}

#[test]
fn xlsx_accepts_blank_cells_beyond_the_header_width() {
    let store = MemStore::default();
    let rows = format!(
        r#"{XLSX_HEADER}<row r="2"><c r="A2"><v>1</v></c><c r="B2" t="inlineStr"><is><t>Ann</t></is></c><c r="C2" t="inlineStr"><is><t>  </t></is></c><c r="D2"/></row>"#
    );
    store.put("exports/wide/a.xlsx", xlsx_with_rows(&rows));
    let (sink, _) = execute_mem(&xlsx_document(), &store, Mode::Extract).expect("blank cells");
    assert_eq!(sink.records[&0].len(), 1);
    assert_eq!(sink.records[&0][0]["name"], json!("Ann"));
}

#[test]
fn xlsx_counts_a_cell_in_error_as_replaced_and_an_empty_cell_as_nothing() {
    let store = MemStore::default();
    // Row 2 holds an error, row 3 an empty cell, row 4 nothing but an error.
    let rows = format!(
        r#"{XLSX_HEADER}<row r="2"><c r="A2"><v>1</v></c><c r="B2" t="e"><v>#DIV/0!</v></c></row><row r="3"><c r="A3"><v>2</v></c><c r="B3"/></row><row r="4"><c r="B4" t="e"><v>#N/A</v></c></row>"#
    );
    store.put("exports/wide/a.xlsx", xlsx_with_rows(&rows));
    let (sink, outcome) = execute_mem(&xlsx_document(), &store, Mode::Extract).expect("rows");
    // A row of errors alone is no row, as before.
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["name"], Value::Null);
    let nulled = &outcome.report.nulled_values[&0];
    assert_eq!(nulled.rows, 1);
    assert_eq!(
        nulled.reasons.keys().cloned().collect::<Vec<_>>(),
        [(
            "name".to_owned(),
            clyote_core::execution::NullReason::Unreadable
        )]
    );
}

#[test]
fn an_object_listed_twice_is_read_once() {
    let store = MemStore {
        list_twice: true,
        ..MemStore::default()
    };
    store.put("exports/reports/q1.xlsx", build_xlsx_bytes());
    let doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "xlsx",
        "streams": [{"name": "summary", "path": "gs://raw/exports/reports/"}]
    });
    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("listed twice");
    assert_eq!(sink.records[&0].len(), 1);
}

#[cfg(unix)]
fn local_test_root(name: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("clyote-files-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[cfg(unix)]
#[test]
fn local_listing_reports_each_file_once_through_aliases_and_cycles() {
    use std::os::unix::fs::symlink;
    let root = local_test_root("alias");
    let real = root.join("real");
    std::fs::create_dir_all(&real).unwrap();
    std::fs::write(real.join("a.csv"), b"id\n1\n").unwrap();
    // A second name for the directory, a second name for the file, and a way back to the root.
    symlink(&real, root.join("alias")).unwrap();
    symlink(real.join("a.csv"), root.join("b.csv")).unwrap();
    symlink(&root, real.join("loop")).unwrap();

    let prefix = format!("{}/", root.display());
    let listed = LocalDirectorySourceStore::new()
        .list(&prefix, 100, Duration::from_secs(5))
        .expect("list");
    let paths: Vec<_> = listed.iter().map(|object| object.path.clone()).collect();
    assert_eq!(paths, vec![format!("{}/real/a.csv", root.display())]);

    let _ = std::fs::remove_dir_all(&root);
}

// Linux only: not every file system takes a name that is not UTF-8.
#[cfg(target_os = "linux")]
#[test]
fn local_listing_says_what_it_leaves_out() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;
    let root = local_test_root("left-out");
    let data = root.join("in");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(data.join("a.csv"), b"id\n1\n").unwrap();
    std::fs::write(root.join("outside.csv"), b"id\n2\n").unwrap();
    symlink(root.join("outside.csv"), data.join("b.csv")).unwrap();
    symlink(root.join("gone.csv"), data.join("c.csv")).unwrap();
    std::fs::write(data.join(OsStr::from_bytes(b"d\xff.csv")), b"id\n3\n").unwrap();
    let _ = clyote_core::sources::warnings::take();

    let prefix = format!("{}/", data.display());
    let listed = LocalDirectorySourceStore::new()
        .list(&prefix, 100, Duration::from_secs(5))
        .expect("list");

    let paths: Vec<_> = listed.iter().map(|object| object.path.clone()).collect();
    assert_eq!(paths, vec![format!("{prefix}a.csv")]);
    assert_eq!(
        clyote_core::sources::warnings::take(),
        vec![format!(
            "3 entries of file://{prefix} were not read: 1 link that leads outside the folder, \
             1 link with no target and 1 name that is not UTF-8."
        )]
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn local_rewrite_with_the_same_length_and_modification_time_is_a_new_generation() {
    let root = local_test_root("rewrite");
    let file = root.join("a.csv");
    let prefix = format!("{}/", root.display());
    let timeout = Duration::from_secs(5);
    let mut store = LocalDirectorySourceStore::new();
    let stamp = std::time::UNIX_EPOCH + Duration::from_secs(1_750_000_000);
    let write = |path: &std::path::Path, bytes: &[u8]| {
        std::fs::write(path, bytes).unwrap();
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(stamp)
            .unwrap();
        // Longer than the coarsest status-change clock tick of a local file system.
        std::thread::sleep(Duration::from_millis(30));
    };
    let listed_once = |store: &mut LocalDirectorySourceStore| {
        let mut listed = store.list(&prefix, 10, timeout).expect("list");
        assert_eq!(listed.len(), 1);
        listed.remove(0)
    };

    write(&file, b"id\n1\n");
    let first = listed_once(&mut store);
    assert_eq!(
        store
            .read_generation(&first.path, first.generation, 1 << 20, timeout)
            .expect("read"),
        Some(b"id\n1\n".to_vec())
    );

    // Rewritten in place: same length, same modification time, other bytes.
    write(&file, b"id\n2\n");
    let second = listed_once(&mut store);
    assert_eq!(second.bytes, first.bytes);
    assert_eq!(second.updated_at, first.updated_at);
    assert_ne!(second.generation, first.generation);
    assert_eq!(
        store
            .read_generation(&first.path, first.generation, 1 << 20, timeout)
            .expect("read of the replaced generation"),
        None
    );

    // Replaced by rename: same length and modification time again.
    let staged = root.join("a.csv.part");
    write(&staged, b"id\n3\n");
    std::fs::rename(&staged, &file).unwrap();
    let third = listed_once(&mut store);
    assert_ne!(third.generation, second.generation);
    assert_ne!(third.generation, first.generation);
    assert_eq!(
        store
            .read_generation(&third.path, third.generation, 1 << 20, timeout)
            .expect("read"),
        Some(b"id\n3\n".to_vec())
    );

    let _ = std::fs::remove_dir_all(&root);
}

fn text_budget() -> DecodeBudget {
    DecodeBudget {
        max_bytes: 1 << 20,
        max_records: 100,
        memory_bytes: 16 << 20,
    }
}

/// One object of a text format, as the next object of `stream`: its schema and its records.
fn read_object(
    format: crate::format::Format,
    text: &str,
    stream: Option<&Arc<Schema>>,
) -> Result<(Arc<Schema>, Vec<Value>), DecodeError> {
    let (schema, batches) = crate::decode::decode_format(
        format,
        text.as_bytes().to_vec(),
        stream,
        &crate::format::FormatOptions::default(),
        text_budget(),
    )?;
    let mut records = Vec::new();
    for batch in &batches {
        records.extend(crate::decode_tabular::batch_to_json_records(batch)?);
    }
    Ok((schema, records))
}

fn csv(text: &str, stream: Option<&Arc<Schema>>) -> Result<(Arc<Schema>, Vec<Value>), DecodeError> {
    read_object(crate::format::Format::Csv, text, stream)
}

fn types(schema: &Schema) -> Vec<DataType> {
    schema
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect()
}

/// One cell of a text format read into a single declared column.
fn declared_cell(
    format: crate::format::Format,
    text: &str,
    column_type: crate::columns::ColumnType,
) -> Result<Value, DecodeError> {
    let declared = crate::columns::Declared::new(vec![crate::columns::Column {
        name: "v".into(),
        column_type,
        nullable: true,
    }]);
    let batches = crate::decode::decode_declared_format(
        format,
        text.as_bytes().to_vec(),
        &declared,
        &crate::format::FormatOptions::default(),
        text_budget(),
    )?;
    let records = crate::decode_tabular::batch_to_json_records(&batches[0])?;
    Ok(records[0]["v"].clone())
}

#[test]
fn a_csv_number_that_would_lose_part_of_its_text_is_text() {
    for text in [
        "00123",
        "-0123",
        "007.5",
        "+5",
        "+5511999990000",
        "9223372036854775808",
        "99999999999999999999",
        "999999999999999.99",
        "1.234567890123456789",
        "1e-400",
    ] {
        let (schema, records) = csv(&format!("v\n{text}\n"), None).expect(text);
        assert_eq!(types(&schema), [DataType::Utf8], "{text}");
        assert_eq!(records, [json!({"v": text})], "{text}");
    }
}

#[test]
fn a_csv_number_that_keeps_its_value_stays_a_number() {
    let (schema, records) = csv("a,b,c,d,e,f\n0,-5,0.5,-0.5,10.50,1e5\n", None).expect("numbers");
    assert_eq!(
        types(&schema),
        [
            DataType::Int64,
            DataType::Int64,
            DataType::Float64,
            DataType::Float64,
            DataType::Float64,
            DataType::Float64,
        ]
    );
    assert_eq!(
        records,
        [json!({"a": 0, "b": -5, "c": 0.5, "d": -0.5, "e": 10.5, "f": 100_000.0})]
    );
}

#[test]
fn a_csv_decimal_as_a_tool_writes_a_float_is_a_number() {
    for text in [
        "0.30000000000000004",
        "46.633308999999997",
        "0.10000000000000001",
        "0.1234567890123456",
    ] {
        let (schema, _) = csv(&format!("v\n{text}\n"), None).expect(text);
        assert_eq!(types(&schema), [DataType::Float64], "{text}");
    }

    let (stream, _) = csv("v\n0.3\n", None).expect("the first object");
    let (_, records) = csv("v\n0.30000000000000004\n", Some(&stream)).expect("the stream reads on");
    assert_eq!(records.len(), 1);
}

#[test]
fn a_csv_text_column_holds_each_cell_as_the_file_writes_it() {
    let (schema, records) =
        csv("id,code\n1,A1\n2,10.50\n3, 7 \n4,TRUE\n5,  \n", None).expect("a mixed column");
    assert_eq!(types(&schema), [DataType::Int64, DataType::Utf8]);
    let codes: Vec<&Value> = records.iter().map(|record| &record["code"]).collect();
    assert_eq!(
        codes,
        [
            &json!("A1"),
            &json!("10.50"),
            &json!(" 7 "),
            &json!("TRUE"),
            &Value::Null
        ]
    );

    // A float column would round the wide integer.
    let (schema, records) = csv("v\n1.5\n12345678901234567\n", None).expect("a wide integer");
    assert_eq!(types(&schema), [DataType::Utf8]);
    assert_eq!(records[1], json!({"v": "12345678901234567"}));
}

#[test]
fn a_later_csv_object_follows_the_column_type_of_the_stream() {
    let (stream, _) = csv("zip,v\n10,1.5\n", None).expect("the first object");
    assert_eq!(types(&stream), [DataType::Int64, DataType::Float64]);
    for object in [
        "zip,v\n00123,1.5\n",
        "zip,v\n1,00123\n",
        "zip,v\n1,12345678901234567\n",
    ] {
        assert!(
            matches!(csv(object, Some(&stream)), Err(DecodeError::Mismatch(_))),
            "{object}"
        );
    }

    let (stream, _) = csv("zip\nA1\n", None).expect("the first object");
    let (_, records) = csv("zip\n00123\n10.50\n", Some(&stream)).expect("a text column");
    assert_eq!(records, [json!({"zip": "00123"}), json!({"zip": "10.50"})]);
}

#[test]
fn a_declared_csv_column_reads_the_text_of_the_cell() {
    use crate::columns::ColumnType;
    use crate::format::Format;

    let cell =
        |text: &str, column_type| declared_cell(Format::Csv, &format!("v\n{text}\n"), column_type);
    for text in ["00123", "10.50", "+5", "99999999999999999999"] {
        assert_eq!(cell(text, ColumnType::String), Ok(json!(text)));
    }
    assert_eq!(cell("00123", ColumnType::Integer), Ok(json!(123)));
    assert_eq!(cell("00123", ColumnType::Number), Ok(json!(123.0)));
    assert_eq!(cell("+5", ColumnType::Integer), Ok(json!(5)));
    for (text, column_type) in [
        ("99999999999999999999", ColumnType::Integer),
        ("9223372036854775808", ColumnType::Integer),
        ("01", ColumnType::Boolean),
        ("007", ColumnType::Binary),
    ] {
        assert!(
            matches!(cell(text, column_type), Err(DecodeError::Mismatch(_))),
            "{text}"
        );
    }
}

#[test]
fn a_json_integer_past_64_bits_is_never_rounded() {
    use crate::columns::ColumnType;
    use crate::format::Format;

    let object = r#"{"v": 18446744073709551616}"#;
    let (schema, records) = read_object(Format::Jsonl, object, None).expect("a wide integer");
    assert_eq!(types(&schema), [DataType::Utf8]);
    assert_eq!(records, [json!({"v": "18446744073709551616"})]);
    assert!(matches!(
        declared_cell(Format::Jsonl, object, ColumnType::Integer),
        Err(DecodeError::Mismatch(_))
    ));
    assert_eq!(
        declared_cell(Format::Jsonl, r#"{"v": 10.50}"#, ColumnType::String),
        Ok(json!("10.50"))
    );
}

#[test]
fn an_xlsx_string_cell_keeps_its_leading_zeros() {
    let store = MemStore::default();
    let rows = format!(
        r#"{XLSX_HEADER}<row r="2"><c r="A2" t="inlineStr"><is><t>00123</t></is></c><c r="B2" t="inlineStr"><is><t>Ann</t></is></c></row>"#
    );
    store.put("exports/wide/a.xlsx", xlsx_with_rows(&rows));
    let (sink, _) = execute_mem(&xlsx_document(), &store, Mode::Extract).expect("text cells");
    assert_eq!(sink.records[&0][0]["id"], json!("00123"));
}

/// The records of one object, read with the columns it declares or with those it holds.
fn read_bytes(
    format: crate::format::Format,
    bytes: Vec<u8>,
    declared: Option<&[(&str, crate::columns::ColumnType)]>,
    memory_bytes: usize,
) -> Result<Vec<Value>, DecodeError> {
    let budget = DecodeBudget {
        max_bytes: 4 << 20,
        max_records: 100_000,
        memory_bytes,
    };
    let options = crate::format::FormatOptions::default();
    let batches = match declared {
        Some(columns) => {
            let declared = crate::columns::Declared::new(
                columns
                    .iter()
                    .map(|(name, column_type)| crate::columns::Column {
                        name: (*name).into(),
                        column_type: *column_type,
                        nullable: true,
                    })
                    .collect(),
            );
            crate::decode::decode_declared_format(format, bytes, &declared, &options, budget)?
        }
        None => crate::decode::decode_format(format, bytes, None, &options, budget)?.1,
    };
    let mut records = Vec::new();
    for batch in &batches {
        records.extend(crate::decode_tabular::batch_to_json_records(batch)?);
    }
    Ok(records)
}

fn inline_cell(reference: &str, text: &str) -> String {
    format!(r#"<c r="{reference}" t="inlineStr"><is><t>{text}</t></is></c>"#)
}

#[test]
fn a_worksheet_column_past_xfd_is_refused() {
    let header = |last: &str| {
        xlsx_with_rows(&format!(
            r#"<row r="1">{}{}</row>"#,
            inline_cell("A1", "id"),
            inline_cell(last, "last")
        ))
    };
    let read = |last: &str| read_bytes(crate::format::Format::Xlsx, header(last), None, 16 << 20);
    assert_eq!(read("XFD1"), Ok(Vec::new()));
    // The next column, and references so long that the whole row could not be allocated.
    for last in ["XFE1", "ZZZZZ1", "ZZZZZZZZZZZZZ1", "ZZZZZZZZZZZZZZZZ1"] {
        assert_eq!(read(last), Err(DecodeError::Unreadable), "{last}");
    }
}

#[test]
fn a_shared_string_in_many_cells_is_charged_before_it_is_copied() {
    use crate::columns::ColumnType;
    use crate::format::Format;

    let long = "a".repeat(1_000_000);
    let workbook = |cells: usize| {
        let mut rows = format!(
            r#"<row r="1">{}{}</row>"#,
            inline_cell("A1", "text"),
            inline_cell("B1", "count")
        );
        for row in 2..cells + 2 {
            rows.push_str(&format!(
                r#"<row r="{row}"><c r="A{row}" t="s"><v>0</v></c><c r="B{row}"><v>1</v></c></row>"#
            ));
        }
        // A count that is no integer: it is only seen once the arrays are being filled.
        rows.push_str(&format!(
            r#"<row>{}</row>"#,
            inline_cell(&format!("B{}", cells + 2), "x")
        ));
        xlsx_with_shared_strings(&rows, &[&long])
    };
    let columns = [("text", ColumnType::String), ("count", ColumnType::Integer)];
    let read = |cells| read_bytes(Format::Xlsx, workbook(cells), Some(&columns), 16 << 20);

    // 200 copies are 200 MB: refused for the memory, before any array is made.
    assert_eq!(read(200), Err(DecodeError::Budget));
    // 3 copies fit, so the object is read up to the value that does not convert.
    assert!(matches!(read(3), Err(DecodeError::Mismatch(_))));

    let inferred = read_bytes(Format::Xlsx, workbook(3), None, 16 << 20).expect("shared text");
    assert_eq!(inferred.len(), 4);
    assert_eq!(inferred[2]["text"], json!(long));
}

#[test]
fn rows_times_columns_over_the_budget_are_refused_before_they_are_built() {
    use crate::columns::ColumnType;
    use crate::format::Format;

    let columns = [("word", ColumnType::String), ("count", ColumnType::Integer)];
    // The last count does not convert: a reader that fills arrays before it counts them would
    // report that, and not the budget.
    let csv = format!("word,count\n{}a,x\n", "a,1\n".repeat(10_000));
    let jsonl = format!(
        "{}{}",
        "{\"word\":\"a\",\"count\":1}\n".repeat(10_000),
        "{\"word\":\"a\",\"count\":\"x\"}\n"
    );
    for (format, text, memory) in [
        (Format::Csv, csv, 128 << 10),
        (Format::Jsonl, jsonl, 320 << 10),
    ] {
        assert_eq!(
            read_bytes(format, text.clone().into_bytes(), Some(&columns), memory),
            Err(DecodeError::Budget),
            "{format:?}"
        );
        assert!(
            matches!(
                read_bytes(format, text.into_bytes(), Some(&columns), 16 << 20),
                Err(DecodeError::Mismatch(_))
            ),
            "{format:?}"
        );
    }
}

#[test]
fn rows_that_each_add_a_column_are_refused_by_the_memory_budget() {
    // 4,000 rows and 4,000 columns are 16 million values, from a file of about 50 KB.
    let text: String = (0..4_000)
        .map(|row| format!("{{\"k{row}\":1}}\n"))
        .collect();
    assert_eq!(
        read_bytes(
            crate::format::Format::Jsonl,
            text.into_bytes(),
            None,
            72 << 20
        ),
        Err(DecodeError::Budget)
    );
}

#[test]
fn an_ordinary_table_fits_a_budget_close_to_its_arrays() {
    let header: Vec<String> = (0..20).map(|column| format!("c{column}")).collect();
    let row: Vec<&str> = (0..20)
        .map(|column| if column % 2 == 0 { "12345" } else { "abcde" })
        .collect();
    let lines = format!("{}\n", row.join(",")).repeat(5_000);
    let csv = format!("{}\n{lines}", header.join(","));
    // About 600 KB of file and 900 KB of arrays.
    let records = read_bytes(crate::format::Format::Csv, csv.into_bytes(), None, 2 << 20)
        .expect("an ordinary table");
    assert_eq!(records.len(), 5_000);
    assert_eq!(records[4_999]["c0"], json!(12345));
    assert_eq!(records[4_999]["c19"], json!("abcde"));
}

#[test]
fn declared_columns_are_the_only_ones_charged() {
    use crate::columns::ColumnType;
    use crate::format::Format;

    let header: Vec<String> = (0..200).map(|column| format!("c{column}")).collect();
    let row = vec!["1"; 200].join(",");
    let lines = format!("{row}\n").repeat(2_000);
    let csv = format!("{}\n{lines}", header.join(","));
    // All 200 columns would take 3 MB of arrays beside the file's 800 KB.
    assert_eq!(
        read_bytes(Format::Csv, csv.clone().into_bytes(), None, 2 << 20),
        Err(DecodeError::Budget)
    );
    let records = read_bytes(
        Format::Csv,
        csv.into_bytes(),
        Some(&[("c7", ColumnType::Integer)]),
        2 << 20,
    )
    .expect("one column of 200");
    assert_eq!(records.len(), 2_000);
    assert_eq!(records[0], json!({"c7": 1}));
}

#[test]
fn a_json_array_is_read_one_element_at_a_time() {
    use crate::format::Format;

    let read = |text: &str| read_bytes(Format::Json, text.as_bytes().to_vec(), None, 1 << 20);
    assert_eq!(
        read(" [ {\"a\": 1, \"b\": \"],\"} ,\n {\"b\": \"x\"} ] ").expect("an array"),
        [json!({"a": 1, "b": "],"}), json!({"a": null, "b": "x"})]
    );
    for text in [
        "[]",
        "[{\"a\":1}",
        "[{\"a\":1},]",
        "[{\"a\":1} {\"a\":2}]",
        "[{\"a\":1}] {}",
        "[1]",
    ] {
        assert_eq!(read(text), Err(DecodeError::Unreadable), "{text}");
    }
}

#[test]
fn a_hashed_column_of_a_text_format_is_read_as_the_file_writes_it() {
    let options = FormatOptions {
        text: ["phone".to_owned(), "card".to_owned()].into(),
        ..FormatOptions::default()
    };
    let budget = crate::decode::DecodeBudget {
        max_bytes: 1 << 20,
        max_records: 10,
        memory_bytes: 1 << 20,
    };
    let declared = crate::columns::Declared::new(
        ["phone", "card"]
            .map(|name| crate::columns::Column {
                name: name.to_owned(),
                column_type: crate::columns::ColumnType::Integer,
                nullable: true,
            })
            .to_vec(),
    )
    .as_text(&options.text);
    let expected = json!({"phone": "+5511999990000", "card": "12345678901234567890123"});
    for (format, body) in [
        (
            crate::format::Format::Csv,
            "phone,card\n+5511999990000,12345678901234567890123\n",
        ),
        (
            crate::format::Format::Jsonl,
            "{\"phone\":\"+5511999990000\",\"card\":12345678901234567890123}\n",
        ),
    ] {
        let read = |batches: Vec<RecordBatch>| {
            crate::decode_tabular::batch_to_json_records(&batches[0]).expect("rows")
        };
        let body = body.as_bytes().to_vec();
        let (_, inferred) =
            crate::decode::decode_format(format, body.clone(), None, &options, budget)
                .expect("an inferred read");
        assert_eq!(read(inferred)[0], expected, "{format:?}");
        let typed =
            crate::decode::decode_declared_format(format, body, &declared, &options, budget)
                .expect("a declared read");
        assert_eq!(read(typed)[0], expected, "{format:?}");
    }
}

#[test]
fn an_xlsx_cell_with_a_malformed_attribute_is_refused() {
    for attributes in [
        r#"r="A2" t=inlineStr"#,
        r#"r="A2" t"#,
        r#"r="A2" r="B2""#,
        r#"r="A2" s="&nbsp;""#,
    ] {
        let rows = format!(r#"{XLSX_HEADER}<row r="2"><c {attributes}><v>1</v></c></row>"#);
        let read = read_bytes(
            crate::format::Format::Xlsx,
            xlsx_with_rows(&rows),
            None,
            16 << 20,
        );
        assert_eq!(read, Err(DecodeError::Unreadable), "{attributes}");
    }
}

#[test]
fn an_xlsx_shared_string_reads_its_references_and_cdata() {
    let rows = format!(
        r#"{XLSX_HEADER}<row r="2"><c r="A2"><v>1</v></c><c r="B2" t="s"><v>0</v></c></row>"#
    );
    let records = read_bytes(
        crate::format::Format::Xlsx,
        xlsx_with_shared_strings(&rows, &["a &amp; b &#65; <![CDATA[<x>]]>"]),
        None,
        16 << 20,
    )
    .expect("a workbook");
    assert_eq!(records[0]["name"], json!("a & b A <x>"));
}

#[test]
fn a_csv_row_longer_than_the_header_is_refused() {
    for (text, detail) in [
        (
            "id,note\n1,a,b\n",
            "line 2 has 3 cells where the header has 2",
        ),
        (
            "id,note\n1,a,\n",
            "line 2 has 3 cells where the header has 2",
        ),
        (
            "id,note\r\n1,a\r\n\r\n2,b,c\r\n",
            "line 4 has 3 cells where the header has 2",
        ),
    ] {
        match csv(text, None) {
            Err(DecodeError::Row { detail: found, .. }) => assert_eq!(found, detail, "{text:?}"),
            other => panic!("{text:?}: {other:?}"),
        }
    }
}

#[test]
fn a_csv_quote_that_is_never_closed_is_refused() {
    for (text, line) in [
        ("id,note\n1,\"a\n2,b\n", 2),
        ("id,\"note\n", 1),
        ("id,note\r\n1,a\r\n2,\"b", 3),
        ("id\n\"", 2),
    ] {
        assert_eq!(
            csv(text, None).err(),
            Some(DecodeError::Damaged(format!(
                "the row that starts on line {line} opens a quote that is never closed"
            ))),
            "{text:?}"
        );
    }
}

#[test]
fn a_csv_file_that_ends_where_its_quotes_are_closed_is_read() {
    for text in [
        "id,note\n1,a",
        "id,note\n1,a\n\n",
        "id,note\r\n1,a\r\n",
        "id,note\r1,a\r",
        "id,note\n1,\"a\"",
    ] {
        let (_, records) = csv(text, None).expect(text);
        assert_eq!(records, [json!({"id": 1, "note": "a"})], "{text:?}");
    }
    let (_, records) = csv("id,note\n1,5\" pipe\n2,\u{ffff}\n", None).expect("cells");
    assert_eq!(records[0]["note"], json!("5\" pipe"));
    assert_eq!(records[1]["note"], json!("\u{ffff}"));
    for text in ["", "\n", "\r\n\r\n"] {
        assert_eq!(
            csv(text, None).err(),
            Some(DecodeError::Unreadable),
            "{text:?}"
        );
    }
}

#[test]
fn a_csv_file_ends_whatever_character_is_its_delimiter() {
    for delimiter in (b'!'..=b'~').filter(|byte| *byte != b'"' && !byte.is_ascii_digit()) {
        let options = FormatOptions {
            delimiter,
            ..FormatOptions::default()
        };
        let text = format!("0{0}1\n2{0}3\n", char::from(delimiter));
        let (_, batches) = crate::decode::decode_format(
            crate::format::Format::Csv,
            text.clone().into_bytes(),
            None,
            &options,
            text_budget(),
        )
        .unwrap_or_else(|error| panic!("{text:?}: {error:?}"));
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 1, "{text:?}");
    }
}

#[test]
fn a_csv_header_without_a_name_says_which_column() {
    assert_eq!(
        csv("id,,note\n1,2,3\n", None).err(),
        Some(DecodeError::Damaged(
            "column 2 of the header has no name".to_owned()
        ))
    );
}

#[test]
fn a_repeated_column_name_is_refused_only_when_it_is_read() {
    use crate::columns::ColumnType;
    use crate::format::Format;

    let text = "id,amount,amount\n1,10,20\n";
    let repeated = Some("the header has column amount twice".to_owned());
    let detail = |error: Option<DecodeError>| match error {
        Some(DecodeError::Row { detail, .. }) => Some(detail),
        _ => None,
    };
    assert_eq!(detail(csv(text, None).err()), repeated);
    let read = |columns: &[(&str, ColumnType)]| {
        read_bytes(
            Format::Csv,
            text.as_bytes().to_vec(),
            Some(columns),
            1 << 20,
        )
    };
    assert_eq!(
        detail(read(&[("amount", ColumnType::Integer)]).err()),
        repeated
    );
    assert_eq!(
        read(&[("id", ColumnType::Integer)]).expect("one column"),
        [json!({"id": 1})]
    );
}

#[test]
fn short_csv_rows_are_null_and_warned_once_for_each_stream() {
    let store = MemStore::default();
    store.put("exports/short/a.csv", b"id,note\n1,a\n".to_vec());
    store.put("exports/short/b.csv", b"id,note\r\n2,b\r\n3\r\n".to_vec());
    store.put("exports/short/c.csv", b"id,note\n4\n".to_vec());
    let doc = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "csv",
        "streams": [{"name": "orders", "path": "gs://raw/exports/short/"}]
    });
    let _ = clyote_core::sources::warnings::take();
    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("short rows");
    assert_eq!(sink.records[&0].len(), 4);
    assert_eq!(sink.records[&0][2]["note"], Value::Null);
    assert_eq!(
        clyote_core::sources::warnings::take(),
        [
            "Stream orders: 2 rows in 2 CSV files have fewer cells than the header, and the missing cells are null. The first is line 3 of exports/short/b.csv."
        ]
    );
}

/// An object with one record of `schema`, an Avro record, holding `values`.
fn avro_object(schema: &str, values: Vec<(&str, apache_avro::types::Value)>) -> Vec<u8> {
    let schema = AvroSchema::parse_str(schema).unwrap();
    let mut writer = AvroWriter::new(&schema, Vec::new()).unwrap();
    let mut record = apache_avro::types::Record::new(&schema).unwrap();
    for (name, value) in values {
        record.put(name, value);
    }
    writer.append_value(record).unwrap();
    writer.into_inner().unwrap()
}

#[test]
fn avro_decimals_times_and_durations_are_their_exact_text() {
    use apache_avro::types::Value as Avro;
    use apache_avro::{Days, Decimal, Duration as AvroDuration, Millis, Months};

    let schema = r#"
    {"type": "record", "name": "order", "namespace": "shop", "fields": [
        {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}},
        {"name": "fee", "type": {"type": "fixed", "name": "money", "size": 32, "logicalType": "decimal", "precision": 10, "scale": 2}},
        {"name": "refund", "type": ["null", {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}]},
        {"name": "total", "type": {"type": "bytes", "logicalType": "decimal", "precision": 38, "scale": 2}},
        {"name": "rate", "type": {"type": "bytes", "logicalType": "big-decimal"}},
        {"name": "first", "type": {"type": "record", "name": "line", "fields": [
            {"name": "price", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}}
        ]}},
        {"name": "second", "type": "line"},
        {"name": "opens", "type": {"type": "int", "logicalType": "time-millis"}},
        {"name": "closes", "type": {"type": "long", "logicalType": "time-micros"}},
        {"name": "span", "type": {"type": "fixed", "name": "span", "size": 12, "logicalType": "duration"}},
        {"name": "none", "type": {"type": "fixed", "name": "empty", "size": 12, "logicalType": "duration"}}
    ]}"#;
    let decimal = |bytes: Vec<u8>| Avro::Decimal(Decimal::new(bytes).unwrap());
    let line = |price: Vec<u8>| Avro::Record(vec![("price".to_owned(), decimal(price))]);
    let duration = |months, days, millis| {
        Avro::Duration(AvroDuration::new(
            Months::new(months),
            Days::new(days),
            Millis::new(millis),
        ))
    };
    let total = 12_345_678_901_234_567_890_123_456_789_012_345_678_i128;
    let bytes = avro_object(
        schema,
        vec![
            ("amount", decimal(vec![0x30, 0x39])),
            ("fee", decimal(vec![0xFB])),
            (
                "refund",
                Avro::Union(1, Box::new(decimal(vec![0x27, 0x10]))),
            ),
            ("total", decimal(total.to_be_bytes().to_vec())),
            ("rate", Avro::BigDecimal("123.45".parse().unwrap())),
            ("first", line(vec![0x00, 0x96])),
            ("second", line(vec![0xFF, 0x6A])),
            ("opens", Avro::TimeMillis(3_600_000)),
            ("closes", Avro::TimeMicros(3_600_250_000)),
            ("span", duration(1, 2, 3_004)),
            ("none", duration(0, 0, 0)),
        ],
    );
    let records =
        read_bytes(crate::format::Format::Avro, bytes.clone(), None, 16 << 20).expect("records");
    assert_eq!(
        records,
        [json!({
            "amount": "123.45",
            "fee": "-0.05",
            "refund": "100.00",
            "total": "123456789012345678901234567890123456.78",
            "rate": "123.45",
            "first": "{\"price\":\"1.50\"}",
            "second": "{\"price\":\"-1.50\"}",
            "opens": "01:00:00",
            "closes": "01:00:00.250",
            "span": "P1M2DT3.004S",
            "none": "PT0S",
        })]
    );
    let typed = read_bytes(
        crate::format::Format::Avro,
        bytes,
        Some(&[("amount", crate::columns::ColumnType::Number)]),
        16 << 20,
    )
    .expect("a declared number");
    assert_eq!(typed, [json!({"amount": 123.45})]);
}

#[test]
fn an_avro_value_that_cannot_be_read_stops_only_a_stream_that_reads_it() {
    use apache_avro::types::Value as Avro;

    let schema = r#"
    {"type": "record", "name": "order", "fields": [
        {"name": "id", "type": "long"},
        {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 50, "scale": 0}}
    ]}"#;
    let wide = 10_i128.pow(38).to_be_bytes().to_vec();
    let bytes = avro_object(
        schema,
        vec![
            ("id", Avro::Long(1)),
            (
                "amount",
                Avro::Decimal(apache_avro::Decimal::new(wide).unwrap()),
            ),
        ],
    );
    assert_eq!(
        read_bytes(crate::format::Format::Avro, bytes.clone(), None, 16 << 20),
        Err(DecodeError::Damaged(
            "column amount holds a decimal of more than 38 digits".to_owned()
        ))
    );
    assert_eq!(
        read_bytes(
            crate::format::Format::Avro,
            bytes,
            Some(&[("id", crate::columns::ColumnType::Integer)]),
            16 << 20,
        ),
        Ok(vec![json!({"id": 1})])
    );
}

/// A workbook of exactly these parts.
fn zip_of(parts: &[(&str, &str)]) -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut buf);
        for (name, xml) in parts {
            zip.start_file(*name, SimpleFileOptions::default()).unwrap();
            zip.write_all(xml.as_bytes()).unwrap();
        }
        zip.finish().unwrap();
    }
    buf.into_inner()
}

/// A workbook of one worksheet and its shared strings, `items` being the `si` elements.
fn worksheet_with_strings(rows: &str, items: &str) -> Vec<u8> {
    zip_of(&[
        ("xl/sharedStrings.xml", &format!("<sst>{items}</sst>")),
        (
            "xl/worksheets/sheet1.xml",
            &format!("<worksheet><sheetData>{rows}</sheetData></worksheet>"),
        ),
    ])
}

fn read_xlsx(bytes: Vec<u8>) -> Result<Vec<Value>, DecodeError> {
    read_bytes(crate::format::Format::Xlsx, bytes, None, 16 << 20)
}

#[test]
fn an_xlsx_empty_shared_string_keeps_the_places_of_the_others() {
    let items = "<si><t>id</t></si><si><t>name</t></si><si/><si><t>b</t></si>";
    let rows = r#"<row><c t="s"><v>0</v></c><c t="s"><v>1</v></c></row><row><c><v>1</v></c><c t="s"><v>3</v></c></row><row><c><v>2</v></c><c t="s"><v>2</v></c></row>"#;
    assert_eq!(
        read_xlsx(worksheet_with_strings(rows, items)),
        Ok(vec![
            json!({"id": 1, "name": "b"}),
            json!({"id": 2, "name": ""})
        ])
    );
}

#[test]
fn an_xlsx_reading_aid_is_no_part_of_the_text() {
    let reading = r#"<rPh sb="0" eb="2"><t>トウキョウ</t></rPh><phoneticPr fontId="1"/>"#;
    let items = format!("<si><t>city</t></si><si><t>東京</t>{reading}</si>");
    let rows = format!(
        r#"<row><c t="s"><v>0</v></c></row><row><c t="s"><v>1</v></c></row><row><c t="inlineStr"><is><t>京都</t>{reading}</is></c></row>"#
    );
    assert_eq!(
        read_xlsx(worksheet_with_strings(&rows, &items)),
        Ok(vec![json!({"city": "東京"}), json!({"city": "京都"})])
    );
}

#[test]
fn an_xlsx_empty_cell_without_a_reference_takes_its_column() {
    let rows = format!(r#"{XLSX_HEADER}<row><c/><c t="inlineStr"><is><t>Ann</t></is></c></row>"#);
    assert_eq!(
        read_xlsx(xlsx_with_rows(&rows)),
        Ok(vec![json!({"id": null, "name": "Ann"})])
    );
}

#[test]
fn an_xlsx_workbook_that_counts_from_1904_reads_its_dates() {
    for flag in ["1", "true"] {
        let workbook = format!(
            r#"<workbook><workbookPr date1904="{flag}"/><sheets><sheet name="Data" sheetId="1" r:id="rId1"/></sheets></workbook>"#
        );
        let bytes = zip_of(&[
            ("xl/workbook.xml", &workbook),
            (
                "xl/styles.xml",
                r#"<styleSheet><cellXfs><xf numFmtId="0"/><xf numFmtId="14"/></cellXfs></styleSheet>"#,
            ),
            (
                "xl/worksheets/sheet1.xml",
                r#"<worksheet><sheetData><row><c t="inlineStr"><is><t>day</t></is></c></row><row><c s="1"><v>44561</v></c></row><row><c s="1"><v>0</v></c></row></sheetData></worksheet>"#,
            ),
        ]);
        assert_eq!(
            read_xlsx(bytes),
            Ok(vec![
                json!({"day": "2026-01-01"}),
                json!({"day": "1904-01-01"})
            ]),
            "{flag}"
        );
    }
}

#[test]
fn an_xlsx_cell_past_the_shared_strings_is_refused() {
    for index in ["2", "x"] {
        let rows =
            format!(r#"<row><c t="s"><v>0</v></c></row><row><c t="s"><v>{index}</v></c></row>"#);
        assert_eq!(
            read_xlsx(worksheet_with_strings(
                &rows,
                "<si><t>id</t></si><si><t>a</t></si>"
            )),
            Err(DecodeError::Damaged(
                "a cell names a shared string the workbook does not have".to_owned()
            )),
            "{index}"
        );
    }
}

#[test]
fn an_xlsx_sheet_with_no_relationship_is_not_guessed() {
    let workbook = r#"<workbook><sheets><sheet name="A" sheetId="1" r:id="rId1"/><sheet name="B" sheetId="2" r:id="rId2"/></sheets></workbook>"#;
    let bytes = zip_of(&[
        ("xl/workbook.xml", workbook),
        (
            "xl/worksheets/sheet1.xml",
            "<worksheet><sheetData/></worksheet>",
        ),
    ]);
    assert_eq!(
        read_xlsx(bytes),
        Err(DecodeError::Damaged(
            "the workbook does not say which file holds the sheet".to_owned()
        ))
    );
}

#[test]
fn xlsx_shared_strings_are_counted_as_they_are_read() {
    let items = format!("<si><t>id</t></si>{}", "<si/>".repeat(10_000));
    let rows = r#"<row><c t="s"><v>0</v></c></row>"#;
    let read = |memory| {
        read_bytes(
            crate::format::Format::Xlsx,
            worksheet_with_strings(rows, &items),
            None,
            memory,
        )
    };
    // About 50 KB of XML and 480 KB of strings.
    assert_eq!(read(256 << 10), Err(DecodeError::Budget));
    assert_eq!(read(16 << 20), Ok(Vec::new()));
}

/// The rows of one Parquet object of `columns`, read with no declared column, with what the run
/// counted.
fn read_parquet_columns(
    columns: Vec<(&str, ArrayRef)>,
    primary_key: &[&str],
    forms: ValueForms,
) -> (Vec<Value>, ExecutionOutcome) {
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let store = MemStore::default();
    store.put("exports/orders/part.parquet", super::tests::parquet(&batch));
    let mut stream = json!({"name": "orders", "path": "gs://raw/exports/orders/"});
    if !primary_key.is_empty() {
        stream["primary_key"] = json!(primary_key);
    }
    let document = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "parquet",
        "streams": [stream]
    });
    let (mut sink, outcome) =
        execute_mem_with_forms(&document, &store, Mode::Extract, forms).expect("rows");
    (sink.records.remove(&0).expect("orders"), outcome)
}

/// The text Arrow shows for a cell.
fn shown(array: &ArrayRef, row: usize) -> Value {
    Value::String(arrow::util::display::array_value_to_string(array.as_ref(), row).unwrap())
}

fn numeric_columns() -> Vec<(&'static str, ArrayRef)> {
    let halves: ArrayRef = Arc::new(Float32Array::from(vec![0.5, f32::NAN]));
    let halves = arrow::compute::cast(halves.as_ref(), &DataType::Float16).unwrap();
    let amount = Decimal128Array::from(vec![123_456_789_012_345_678_i128, 12_340])
        .with_precision_and_scale(20, 2)
        .unwrap();
    vec![
        ("i8", Arc::new(Int8Array::from(vec![42, -1]))),
        ("i16", Arc::new(Int16Array::from(vec![42, -1]))),
        ("i32", Arc::new(Int32Array::from(vec![42, -1]))),
        ("u8", Arc::new(UInt8Array::from(vec![42, 1]))),
        ("u16", Arc::new(UInt16Array::from(vec![42, 1]))),
        ("u32", Arc::new(UInt32Array::from(vec![42, 1]))),
        ("u64", Arc::new(UInt64Array::from(vec![u64::MAX, 1]))),
        ("f16", halves),
        ("f32", Arc::new(Float32Array::from(vec![0.1, f32::NAN]))),
        ("amount", Arc::new(amount)),
        (
            "at",
            Arc::new(TimestampMillisecondArray::from(vec![1_767_323_045_006, 0])),
        ),
        (
            "seen",
            Arc::new(
                TimestampNanosecondArray::from(vec![1_767_323_045_000_000_007, 0])
                    .with_timezone("UTC"),
            ),
        ),
    ]
}

#[test]
fn a_parquet_number_is_a_number_with_every_digit() {
    let columns = numeric_columns();
    let (rows, outcome) = read_parquet_columns(columns.clone(), &[], every_number());
    let mut expected: Value = serde_json::from_str(
        r#"{"i8":42,"i16":42,"i32":42,"u8":42,"u16":42,"u32":42,"u64":18446744073709551615,
            "f16":0.5,"f32":0.1,"amount":1234567890123456.78}"#,
    )
    .unwrap();
    // A timestamp is not a number: it keeps the text Arrow shows.
    for (name, array) in &columns {
        if matches!(array.data_type(), DataType::Timestamp(..)) {
            expected[*name] = shown(array, 0);
        }
    }
    assert_eq!(rows[0], expected);
    assert_eq!(rows[1]["amount"].to_string(), "123.40");
    assert_eq!(rows[1]["f16"], Value::Null);
    assert_eq!(rows[1]["f32"], Value::Null);
    assert_eq!(
        outcome.report.nulled_values[&0].by_field,
        BTreeMap::from([("f16".to_owned(), 1), ("f32".to_owned(), 1)])
    );
}

#[test]
fn a_parquet_column_that_takes_no_number_keeps_its_text() {
    let columns = numeric_columns();
    let (rows, outcome) = read_parquet_columns(columns.clone(), &[], ValueForms::default());
    for (row, record) in rows.iter().enumerate() {
        for (name, array) in &columns {
            assert_eq!(record[*name], shown(array, row), "{name} of row {row}");
        }
    }
    assert_eq!(rows[1]["f32"], json!("NaN"));
    assert!(outcome.report.nulled_values.is_empty());
}

#[test]
fn a_listed_parquet_column_takes_the_numbers_it_can_hold() {
    let decimal = |values: Vec<i128>, precision, scale| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(precision, scale)
                .unwrap(),
        )
    };
    let long = 123_456_789_012_345_678_i128;
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", decimal(vec![long, 1], 38, 0)),
        ("total", decimal(vec![long, 1], 38, 0)),
        ("units", decimal(vec![4200, 4250], 10, 2)),
        ("visits", Arc::new(UInt64Array::from(vec![u64::MAX, 7]))),
        ("ratio", Arc::new(Float32Array::from(vec![f32::NAN, 0.5]))),
        ("code", Arc::new(Int32Array::from(vec![42, 7]))),
    ];
    let numbers = NumberColumns::Only(BTreeMap::from([
        ("id".to_owned(), NumberColumn::Integer),
        ("total".to_owned(), NumberColumn::Number),
        ("units".to_owned(), NumberColumn::Integer),
        ("visits".to_owned(), NumberColumn::Integer),
        ("ratio".to_owned(), NumberColumn::Number),
    ]));
    let forms = ValueForms {
        numbers,
        ..ValueForms::default()
    };
    let (rows, outcome) = read_parquet_columns(columns, &[], forms);
    // What a column cannot hold stays text, for the destination to judge as text.
    assert_eq!(
        rows,
        [
            json!({"id": 123_456_789_012_345_678_i64, "total": "123456789012345678",
                "units": 42, "visits": "18446744073709551615", "ratio": null, "code": "42"}),
            json!({"id": 1, "total": 1, "units": "42.50", "visits": 7, "ratio": 0.5, "code": "7"}),
        ]
    );
    assert_eq!(
        outcome.report.nulled_values[&0].by_field,
        BTreeMap::from([("ratio".to_owned(), 1)])
    );
}

#[test]
fn a_nested_key_or_checked_column_keeps_the_text_arrow_shows() {
    let list = |value: i32| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(value)]),
        ]))
    };
    let columns: Vec<(&str, ArrayRef)> =
        vec![("key", list(1)), ("checked", list(2)), ("free", list(3))];
    for forms in [every_number(), ValueForms::default()] {
        let forms = ValueForms {
            checked: BTreeSet::from(["checked".to_owned()]),
            ..forms
        };
        let (rows, _) = read_parquet_columns(columns.clone(), &["key"], forms);
        assert_eq!(rows[0]["key"], shown(&columns[0].1, 0));
        assert_eq!(rows[0]["checked"], shown(&columns[1].1, 0));
        assert_eq!(rows[0]["free"], json!("[3]"));
    }
}

#[test]
fn a_column_protect_names_keeps_its_text_with_and_without_a_destination() {
    let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)])]);
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("phone", Arc::new(Int32Array::from(vec![42]))),
        ("card", Arc::new(list)),
    ];
    let batch = RecordBatch::try_from_iter(columns.clone()).unwrap();
    let named = BTreeSet::from(["phone".to_owned(), "card".to_owned()]);
    let forms = crate::decode_tabular::JsonForms {
        numbers: NumberColumns::All,
        protected: named.clone(),
        shown: named,
    };
    let rows = crate::decode_tabular::json_records(&batch, &forms, &mut Vec::new()).unwrap();
    assert_eq!(rows[0]["phone"], json!("42"));
    assert_eq!(rows[0]["card"], shown(&columns[1].1, 0));
}

#[test]
fn a_nested_parquet_value_is_json_text_that_reads_back() {
    let note: ArrayRef = Arc::new(StringArray::from(vec![r#"a, "b""#]));
    let price: ArrayRef = Arc::new(
        Decimal128Array::from(vec![1250])
            .with_precision_and_scale(10, 2)
            .unwrap(),
    );
    let sent: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![1_767_323_045_006]));
    let delivery = StructArray::from(vec![
        (
            Arc::new(Field::new("sent", sent.data_type().clone(), false)),
            sent,
        ),
        (Arc::new(Field::new("note", DataType::Utf8, false)), note),
        (
            Arc::new(Field::new("price", DataType::Decimal128(10, 2), false)),
            price,
        ),
    ]);
    let quantities =
        ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), None])]);
    let levels =
        ListArray::from_iter_primitive::<Float32Type, _, _>(vec![Some(vec![Some(f32::NAN)])]);
    let mut labels = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    labels.keys().append_value("gift");
    labels.values().append_value(1);
    labels.append(true).unwrap();
    let mut codes = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
    codes.keys().append_value(7);
    codes.values().append_value("express");
    codes.append(true).unwrap();
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("delivery", Arc::new(delivery)),
        ("quantities", Arc::new(quantities)),
        ("levels", Arc::new(levels)),
        ("labels", Arc::new(labels.finish())),
        ("codes", Arc::new(codes.finish())),
    ];
    // The same text whether or not the run has a destination.
    for forms in [every_number(), ValueForms::default()] {
        let (rows, outcome) = read_parquet_columns(columns.clone(), &[], forms);
        for (name, expected) in [
            (
                "delivery",
                r#"{"sent":"2026-01-02T03:04:05.006+00:00","note":"a, \"b\"","price":12.50}"#,
            ),
            ("quantities", "[1,null]"),
            ("levels", "[null]"),
            ("labels", r#"{"gift":1}"#),
            ("codes", r#"[{"key":7,"value":"express"}]"#),
        ] {
            let text = rows[0][name].as_str().expect(name);
            assert_eq!(
                serde_json::from_str::<Value>(text).unwrap(),
                serde_json::from_str::<Value>(expected).unwrap(),
                "{name}"
            );
        }
        assert_eq!(
            outcome.report.nulled_values[&0].by_field,
            BTreeMap::from([("levels".to_owned(), 1)])
        );
    }
}

#[test]
fn an_xlsx_integer_is_read_digit_by_digit() {
    let column = |values: &[&str]| {
        let mut rows = format!(r#"<row r="1">{}</row>"#, inline_cell("A1", "id"));
        for (index, value) in values.iter().enumerate() {
            let row = index + 2;
            rows.push_str(&format!(
                r#"<row r="{row}"><c r="A{row}"><v>{value}</v></c></row>"#
            ));
        }
        let read = read_xlsx(xlsx_with_rows(&rows)).expect("rows");
        read.into_iter()
            .map(|record| record["id"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        column(&["9007199254740993", "9223372036854775807", "1E3", "42.0"]),
        [
            json!(9_007_199_254_740_993_i64),
            json!(i64::MAX),
            json!(1000),
            json!(42)
        ]
    );
    // One past the last integer of 64 bits is a rounded number, not the last integer.
    assert_ne!(column(&["9223372036854775808"]), [json!(i64::MAX)]);
}

#[test]
fn a_sample_stops_after_its_rows_and_says_that_the_stream_was_cut() {
    let store = MemStore::default();
    let object = |from: u32| {
        (from..from + 400)
            .map(|id| format!("{{\"id\":{id}}}\n"))
            .collect::<String>()
            .into_bytes()
    };
    for (name, from) in [("a", 0), ("b", 400), ("c", 800)] {
        store.put(&format!("landing/{name}.jsonl"), object(from));
    }
    let document = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "jsonl",
        "streams": [{"name": "orders", "path": "gs://bucket/landing/"}],
    });

    let (sink, outcome) =
        execute_mem(&document, &store, Mode::Sample { pages: 1 }).expect("a sample");
    assert_eq!(sink.records[&0].len(), 512);
    assert_eq!(outcome.report.records, 512);
    assert!(outcome.report.incomplete_streams.contains(&0));

    let (sink, outcome) =
        execute_mem(&document, &store, Mode::Sample { pages: 3 }).expect("a sample");
    assert_eq!(sink.records[&0].len(), 1200);
    assert!(outcome.report.incomplete_streams.is_empty());
}

#[test]
fn a_sample_reads_a_bounded_number_of_objects() {
    let store = MemStore::default();
    for id in 0..70 {
        store.put(
            &format!("landing/{id:03}.jsonl"),
            format!("{{\"id\":{id}}}\n").into_bytes(),
        );
    }
    let document = json!({
        "api_version": "clyote/v1",
        "kind": "files",
        "format": "jsonl",
        "streams": [{"name": "orders", "path": "gs://bucket/landing/"}],
    });

    let (sink, outcome) =
        execute_mem(&document, &store, Mode::Sample { pages: 1 }).expect("a sample");
    assert_eq!(sink.records[&0].len(), 64);
    assert!(outcome.report.incomplete_streams.contains(&0));
}
