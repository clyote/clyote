//! Pure-Rust Microsoft Excel (`.xlsx` / OOXML) decoder for the `files` source family.
//!
//! Reads standard Office Open XML workbooks using `zip` and `quick-xml`: resolves named or first
//! worksheets via `xl/workbook.xml` and `xl/_rels/workbook.xml.rels`, loads `xl/sharedStrings.xml`,
//! detects date/timestamp cell styles from `xl/styles.xml`, and enforces bounded decompression
//! limits against zip bombs.
//!
//! Each cell is read and charged one at a time, and a cell that shows a shared string points at the
//! workbook's one copy of it: a small file cannot ask for a copy of a large string per cell.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Read};
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use chrono::{Duration, NaiveDate};
use quick_xml::events::Event;
use quick_xml::{Reader, XmlVersion};
use serde_json::Value;
use zip::ZipArchive;

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{
    Cell, Columns, RowSink, TableReader, table_to_batches, table_to_declared_batches,
};
use crate::format::FormatOptions;
use clyote_core::execution::NullReason;
use clyote_core::mapping::value_forms::number_of_double;

/// Upper bound on total decompressed XML bytes read from one `.xlsx` workbook.
const MAX_XML_UNPACK_MULTIPLIER: usize = 8;

/// What a shared string takes besides its text.
const SHARED_STRING_BYTES: usize = 48;

/// The columns a worksheet has, `A` to `XFD`.
const MAX_COLUMNS: usize = 16_384;

const STRAY_CELL: &str = "A row of an object does not fit its header, so the run stopped before it committed. Name the missing column in the header, or clear the cell.";

pub(crate) fn decode_xlsx(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let table = open_xlsx(&bytes, options.sheet.as_deref(), budget)?;
    table_to_batches(&table, stream, &options.text, bytes.len(), budget)
}

pub(crate) fn decode_xlsx_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let table = open_xlsx(&bytes, options.sheet.as_deref(), budget)?;
    table_to_declared_batches(&table, declared, bytes.len(), budget)
}

/// One worksheet, unpacked, with what its cells refer to.
struct Worksheet {
    xml: String,
    shared_strings: Vec<Arc<str>>,
    date_styles: BTreeSet<usize>,
    /// Whether the workbook counts its dates from 1904.
    date1904: bool,
}

fn open_xlsx(
    bytes: &[u8],
    requested_sheet: Option<&str>,
    budget: DecodeBudget,
) -> Result<Worksheet, DecodeError> {
    if bytes.len() > budget.max_bytes {
        return Err(DecodeError::Budget);
    }
    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|_| DecodeError::Unreadable)?;
    let xml_limit = budget
        .max_bytes
        .saturating_mul(MAX_XML_UNPACK_MULTIPLIER)
        .min(budget.memory_bytes);
    let mut unpacked_total = 0_usize;

    let (sheet_path, date1904) = resolve_sheet_path(
        &mut archive,
        requested_sheet,
        xml_limit,
        &mut unpacked_total,
    )?;
    let shared_strings = match read_optional_entry(
        &mut archive,
        "xl/sharedStrings.xml",
        xml_limit,
        &mut unpacked_total,
    )? {
        Some(xml) => parse_shared_strings(&xml, budget)?,
        None => Vec::new(),
    };
    let date_styles = match read_optional_entry(
        &mut archive,
        "xl/styles.xml",
        xml_limit,
        &mut unpacked_total,
    )? {
        Some(xml) => parse_date_styles(&xml)?,
        None => BTreeSet::new(),
    };
    let xml = read_entry(&mut archive, &sheet_path, xml_limit, &mut unpacked_total)?;
    Ok(Worksheet {
        xml,
        shared_strings,
        date_styles,
        date1904,
    })
}

fn read_optional_entry(
    archive: &mut ZipArchive<Cursor<&[u8]>>,
    name: &str,
    limit: usize,
    unpacked_total: &mut usize,
) -> Result<Option<String>, DecodeError> {
    match archive.by_name(name) {
        Ok(mut entry) => read_bounded_utf8(&mut entry, limit, unpacked_total).map(Some),
        Err(zip::result::ZipError::FileNotFound) => Ok(None),
        Err(_) => Err(DecodeError::Unreadable),
    }
}

fn read_entry(
    archive: &mut ZipArchive<Cursor<&[u8]>>,
    name: &str,
    limit: usize,
    unpacked_total: &mut usize,
) -> Result<String, DecodeError> {
    let mut entry = archive.by_name(name).map_err(|_| DecodeError::Unreadable)?;
    read_bounded_utf8(&mut entry, limit, unpacked_total)
}

fn read_bounded_utf8<R: Read>(
    reader: &mut R,
    limit: usize,
    unpacked_total: &mut usize,
) -> Result<String, DecodeError> {
    let remaining = limit.saturating_sub(*unpacked_total);
    let mut buf = Vec::new();
    reader
        .take(remaining.saturating_add(1) as u64)
        .read_to_end(&mut buf)
        .map_err(|_| DecodeError::Unreadable)?;
    if buf.len() > remaining {
        return Err(DecodeError::Budget);
    }
    *unpacked_total = unpacked_total.saturating_add(buf.len());
    String::from_utf8(buf).map_err(|_| DecodeError::Unreadable)
}

fn resolve_sheet_path(
    archive: &mut ZipArchive<Cursor<&[u8]>>,
    requested_sheet: Option<&str>,
    limit: usize,
    unpacked_total: &mut usize,
) -> Result<(String, bool), DecodeError> {
    let workbook_xml = read_optional_entry(archive, "xl/workbook.xml", limit, unpacked_total)?;
    let rels_xml =
        read_optional_entry(archive, "xl/_rels/workbook.xml.rels", limit, unpacked_total)?;
    let Some(workbook_xml) = workbook_xml else {
        if requested_sheet.is_some() {
            return Err(DecodeError::Unreadable);
        }
        return Ok(("xl/worksheets/sheet1.xml".to_owned(), false));
    };
    let (sheets, date1904) = parse_workbook_sheets(&workbook_xml)?;
    let chosen = match requested_sheet {
        Some(wanted) => sheets
            .iter()
            .find(|(name, _)| name == wanted)
            .ok_or(DecodeError::Unreadable)?,
        None => sheets.first().ok_or(DecodeError::Unreadable)?,
    };
    if let Some(rels_xml) = rels_xml {
        let rels = parse_relationships(&rels_xml)?;
        if let Some(target) = rels.get(&chosen.1) {
            return Ok((normalize_xl_target(target), date1904));
        }
    }
    // Which file holds a sheet is only certain without its relationship when there is one sheet.
    if sheets.len() > 1 {
        return Err(DecodeError::Damaged(
            "the workbook does not say which file holds the sheet".to_owned(),
        ));
    }
    Ok(("xl/worksheets/sheet1.xml".to_owned(), date1904))
}

fn normalize_xl_target(target: &str) -> String {
    let trimmed = target.trim_start_matches('/');
    if trimmed.starts_with("xl/") {
        trimmed.to_owned()
    } else {
        format!("xl/{trimmed}")
    }
}

fn local_name(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

/// The attributes of one element. A malformed one, or a name written twice, refuses the
/// workbook: reading past it would drop the type or the style of a cell.
fn attributes<'a>(
    element: &'a quick_xml::events::BytesStart<'_>,
) -> impl Iterator<Item = Result<quick_xml::events::attributes::Attribute<'a>, DecodeError>> {
    element
        .attributes()
        .map(|attribute| attribute.map_err(|_| DecodeError::Unreadable))
}

/// The sheets of a workbook, each with the ID of its relationship.
type Sheets = Vec<(String, String)>;

/// The sheets, and whether the workbook counts its dates from 1904.
fn parse_workbook_sheets(xml: &str) -> Result<(Sheets, bool), DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut sheets = Vec::new();
    let mut date1904 = false;
    loop {
        match reader.read_event() {
            Ok(Event::Start(e) | Event::Empty(e))
                if local_name(e.name().as_ref()) == "workbookPr" =>
            {
                for attr in attributes(&e) {
                    let attr = attr?;
                    if local_name(attr.key.as_ref()) == "date1904" {
                        let val = attr
                            .normalized_value(XmlVersion::Explicit1_0)
                            .map_err(|_| DecodeError::Unreadable)?;
                        date1904 = matches!(&*val, "1" | "true");
                    }
                }
            }
            Ok(Event::Start(e) | Event::Empty(e)) if local_name(e.name().as_ref()) == "sheet" => {
                let mut name = None;
                let mut rel_id = None;
                for attr in attributes(&e) {
                    let attr = attr?;
                    let key = local_name(attr.key.as_ref());
                    let val = attr
                        .normalized_value(XmlVersion::Explicit1_0)
                        .map_err(|_| DecodeError::Unreadable)?
                        .into_owned();
                    if key == "name" {
                        name = Some(val);
                    } else if key == "id" {
                        rel_id = Some(val);
                    }
                }
                if let (Some(name), Some(rel_id)) = (name, rel_id) {
                    sheets.push((name, rel_id));
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }
    Ok((sheets, date1904))
}

fn parse_relationships(xml: &str) -> Result<BTreeMap<String, String>, DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut rels = BTreeMap::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(e) | Event::Empty(e))
                if local_name(e.name().as_ref()) == "Relationship" =>
            {
                let mut id = None;
                let mut target = None;
                for attr in attributes(&e) {
                    let attr = attr?;
                    let key = local_name(attr.key.as_ref());
                    let val = attr
                        .normalized_value(XmlVersion::Explicit1_0)
                        .map_err(|_| DecodeError::Unreadable)?
                        .into_owned();
                    if key == "Id" {
                        id = Some(val);
                    } else if key == "Target" {
                        target = Some(val);
                    }
                }
                if let (Some(id), Some(target)) = (id, target) {
                    rels.insert(id, target);
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }
    Ok(rels)
}

fn parse_shared_strings(xml: &str, budget: DecodeBudget) -> Result<Vec<Arc<str>>, DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut strings: Vec<Arc<str>> = Vec::new();
    let mut memory = 0_usize;
    // Each string is counted before it is kept.
    let mut keep = |text: &str| -> Result<(), DecodeError> {
        memory = memory
            .saturating_add(text.len())
            .saturating_add(SHARED_STRING_BYTES);
        if memory > budget.memory_bytes {
            return Err(DecodeError::Budget);
        }
        strings.push(Arc::from(text));
        Ok(())
    };
    let mut in_si = false;
    let mut in_t = false;
    // The reading of a Japanese text, which is no part of it.
    let mut in_rph = false;
    let mut current = String::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => match local_name(e.name().as_ref()) {
                "si" => {
                    in_si = true;
                    current.clear();
                }
                "rPh" if in_si => in_rph = true,
                "t" if in_si && !in_rph => in_t = true,
                _ => {}
            },
            Ok(Event::Empty(e)) if local_name(e.name().as_ref()) == "si" => keep("")?,
            Ok(Event::End(e)) => match local_name(e.name().as_ref()) {
                "si" => {
                    keep(&current)?;
                    in_si = false;
                    in_t = false;
                    in_rph = false;
                }
                "rPh" => in_rph = false,
                "t" => in_t = false,
                _ => {}
            },
            Ok(Event::Text(text)) if in_si && in_t => {
                current.push_str(&text);
            }
            Ok(Event::GeneralRef(entity)) if in_si && in_t => {
                append_general_ref(&mut current, &entity)?;
            }
            Ok(Event::CData(cdata)) if in_si && in_t => {
                current.push_str(&cdata);
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }
    Ok(strings)
}

fn parse_date_styles(xml: &str) -> Result<BTreeSet<usize>, DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut custom_date_fmts: BTreeSet<u32> = BTreeSet::new();
    let mut date_xf_indices: BTreeSet<usize> = BTreeSet::new();
    let mut in_cell_xfs = false;
    let mut xf_index = 0_usize;
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => match local_name(e.name().as_ref()) {
                "cellXfs" => in_cell_xfs = true,
                "numFmt" => record_custom_date_fmt(&e, &mut custom_date_fmts)?,
                "xf" if in_cell_xfs => {
                    record_date_xf(&e, xf_index, &custom_date_fmts, &mut date_xf_indices)?;
                    xf_index += 1;
                }
                _ => {}
            },
            Ok(Event::Empty(e)) => match local_name(e.name().as_ref()) {
                "numFmt" => record_custom_date_fmt(&e, &mut custom_date_fmts)?,
                "xf" if in_cell_xfs => {
                    record_date_xf(&e, xf_index, &custom_date_fmts, &mut date_xf_indices)?;
                    xf_index += 1;
                }
                _ => {}
            },
            Ok(Event::End(e)) if local_name(e.name().as_ref()) == "cellXfs" => {
                in_cell_xfs = false;
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }
    Ok(date_xf_indices)
}

fn record_custom_date_fmt(
    e: &quick_xml::events::BytesStart<'_>,
    out: &mut BTreeSet<u32>,
) -> Result<(), DecodeError> {
    let mut fmt_id = None;
    let mut code = None;
    for attr in attributes(e) {
        let attr = attr?;
        let key = local_name(attr.key.as_ref());
        let val = attr
            .normalized_value(XmlVersion::Explicit1_0)
            .map_err(|_| DecodeError::Unreadable)?
            .into_owned();
        if key == "numFmtId" {
            fmt_id = val.parse::<u32>().ok();
        } else if key == "formatCode" {
            code = Some(val);
        }
    }
    if let (Some(id), Some(code)) = (fmt_id, code)
        && looks_like_date_format(&code)
    {
        out.insert(id);
    }
    Ok(())
}

fn record_date_xf(
    e: &quick_xml::events::BytesStart<'_>,
    xf_index: usize,
    custom_date_fmts: &BTreeSet<u32>,
    out: &mut BTreeSet<usize>,
) -> Result<(), DecodeError> {
    for attr in attributes(e) {
        let attr = attr?;
        if local_name(attr.key.as_ref()) == "numFmtId" {
            let val = attr
                .normalized_value(XmlVersion::Explicit1_0)
                .map_err(|_| DecodeError::Unreadable)?;
            if let Ok(id) = val.parse::<u32>()
                && (is_builtin_date_fmt(id) || custom_date_fmts.contains(&id))
            {
                out.insert(xf_index);
            }
        }
    }
    Ok(())
}

fn is_builtin_date_fmt(id: u32) -> bool {
    matches!(id, 14..=22 | 45..=47)
}

fn looks_like_date_format(code: &str) -> bool {
    let mut stripped = String::new();
    let mut in_quotes = false;
    let mut in_brackets = false;
    for ch in code.chars() {
        match ch {
            '"' => in_quotes = !in_quotes,
            '[' if !in_quotes => in_brackets = true,
            ']' if !in_quotes => in_brackets = false,
            c if !in_quotes && !in_brackets => stripped.push(c.to_ascii_lowercase()),
            _ => {}
        }
    }
    (stripped.contains("yy") || stripped.contains("dd"))
        && !stripped.contains('#')
        && !stripped.contains("0.0")
}

fn excel_serial_to_iso(serial: f64, date1904: bool) -> Option<String> {
    if !serial.is_finite() || serial < 0.0 {
        return None;
    }
    // The 1904 system starts on the day the other one numbers 1462.
    let serial = if date1904 { serial + 1462.0 } else { serial };
    if serial > 2_958_465.0 {
        return None;
    }
    // Excel 1900 date system: serial 1 = 1900-01-01, serial 60 is the non-existent 1900-02-29.
    let days = serial.floor() as i64;
    let adjusted_days = if days >= 60 { days - 1 } else { days };
    let base = NaiveDate::from_ymd_opt(1899, 12, 31)?;
    let date = base.checked_add_signed(Duration::days(adjusted_days))?;
    let frac = serial - serial.floor();
    if frac.abs() < 1e-9 {
        Some(date.format("%Y-%m-%d").to_string())
    } else {
        let secs = (frac * 86_400.0).round() as i64;
        let dt = date
            .and_hms_opt(0, 0, 0)?
            .checked_add_signed(Duration::seconds(secs))?;
        Some(dt.and_utc().to_rfc3339())
    }
}

fn parse_cell_col_index(cell_ref: &str) -> Option<usize> {
    let mut col = 0_usize;
    let mut saw_letter = false;
    for b in cell_ref.bytes() {
        if b.is_ascii_alphabetic() {
            saw_letter = true;
            let digit = usize::from(b.to_ascii_uppercase() - b'A') + 1;
            // A reference of many letters stays past the last column, where it is refused.
            col = col.saturating_mul(26).saturating_add(digit);
        } else {
            break;
        }
    }
    saw_letter.then(|| col - 1)
}

/// The column, type and style of the cell `element` opens; `next_col` when it names no column.
fn cell_attributes(
    element: &quick_xml::events::BytesStart<'_>,
    next_col: usize,
) -> Result<(usize, String, Option<usize>), DecodeError> {
    let mut column = None;
    let mut cell_type = String::new();
    let mut style = None;
    for attr in attributes(element) {
        let attr = attr?;
        let key = local_name(attr.key.as_ref());
        let val = attr
            .normalized_value(XmlVersion::Explicit1_0)
            .map_err(|_| DecodeError::Unreadable)?
            .into_owned();
        match key {
            "r" => column = parse_cell_col_index(&val),
            "t" => cell_type = val,
            "s" => style = val.parse::<usize>().ok(),
            _ => {}
        }
    }
    let column = column.unwrap_or(next_col);
    if column >= MAX_COLUMNS {
        return Err(DecodeError::Unreadable);
    }
    Ok((column, cell_type, style))
}

impl TableReader for Worksheet {
    fn read(&self, columns: &mut Columns<'_>, row: &mut RowSink<'_>) -> Result<(), DecodeError> {
        let mut reader = Reader::from_str(&self.xml);
        // The columns of the header row, once it is read.
        let mut header: Option<usize> = None;
        let mut data_rows = 0_usize;
        let mut cells: Vec<(usize, Cell)> = Vec::new();
        let mut in_row = false;
        let mut current_row: BTreeMap<usize, Cell> = BTreeMap::new();
        let mut next_col = 0_usize;

        let mut in_cell = false;
        let mut cell_col = 0_usize;
        let mut cell_type = String::new();
        let mut cell_style: Option<usize> = None;
        let mut in_v = false;
        let mut in_is = false;
        let mut in_t = false;
        let mut in_rph = false;
        let mut cell_text = String::new();

        loop {
            match reader.read_event() {
                Ok(Event::Start(e)) => match local_name(e.name().as_ref()) {
                    "row" => {
                        in_row = true;
                        current_row.clear();
                        next_col = 0;
                    }
                    "c" if in_row => {
                        in_cell = true;
                        cell_text.clear();
                        in_v = false;
                        in_is = false;
                        in_t = false;
                        in_rph = false;
                        (cell_col, cell_type, cell_style) = cell_attributes(&e, next_col)?;
                        next_col = cell_col + 1;
                    }
                    "v" if in_cell => in_v = true,
                    "is" if in_cell => in_is = true,
                    "rPh" if in_cell => in_rph = true,
                    "t" if in_cell && in_is && !in_rph => in_t = true,
                    _ => {}
                },
                // A cell with nothing in it still takes its column.
                Ok(Event::Empty(e)) if in_row && local_name(e.name().as_ref()) == "c" => {
                    let (column, ..) = cell_attributes(&e, next_col)?;
                    next_col = column + 1;
                }
                Ok(Event::End(e)) => match local_name(e.name().as_ref()) {
                    "v" => in_v = false,
                    "is" => in_is = false,
                    "t" => in_t = false,
                    "rPh" => in_rph = false,
                    "c" if in_cell => {
                        if let Some(value) = self.decode_cell(&cell_type, cell_style, &cell_text)? {
                            current_row.insert(cell_col, value);
                        }
                        in_cell = false;
                    }
                    "row" if in_row => {
                        in_row = false;
                        // A header cell in error names no column, and a row of nothing but
                        // errors is no row, as an empty one is none.
                        if header.is_none()
                            || current_row
                                .values()
                                .all(|cell| matches!(cell, Cell::Replaced(_)))
                        {
                            current_row.retain(|_, cell| !matches!(cell, Cell::Replaced(_)));
                        }
                        let Some(&max_col) = current_row.keys().next_back() else {
                            continue;
                        };
                        let Some(width) = header else {
                            for idx in 0..=max_col {
                                let label = match current_row.get(&idx) {
                                    Some(Cell::Shared(s)) if !s.trim().is_empty() => {
                                        s.trim().to_owned()
                                    }
                                    Some(Cell::Value(Value::String(s))) if !s.trim().is_empty() => {
                                        s.trim().to_owned()
                                    }
                                    Some(Cell::Shared(s)) => {
                                        Value::String(s.to_string()).to_string()
                                    }
                                    Some(Cell::Value(other)) => other.to_string(),
                                    Some(Cell::Replaced(_)) | None => {
                                        format!("column_{}", idx + 1)
                                    }
                                };
                                columns.push(label)?;
                            }
                            header = Some(max_col + 1);
                            current_row.clear();
                            continue;
                        };
                        data_rows += 1;
                        // A value to the right of the last header cell has no column to go to.
                        // The worksheet is refused so the value is not dropped.
                        if let Some((idx, _)) = current_row
                            .range(width..)
                            .find(|(_, value)| !is_blank_cell(value))
                        {
                            return Err(DecodeError::Row {
                                message: STRAY_CELL,
                                detail: format!(
                                    "data row {data_rows} holds a value in column {}, beyond the {width} header columns",
                                    idx + 1,
                                ),
                            });
                        }
                        cells.clear();
                        cells.extend(
                            std::mem::take(&mut current_row)
                                .into_iter()
                                .filter(|(idx, _)| columns.wants(*idx)),
                        );
                        row(&cells)?;
                    }
                    _ => {}
                },
                Ok(Event::Text(text)) if in_cell && (in_v || (in_is && in_t)) => {
                    cell_text.push_str(&text);
                }
                Ok(Event::GeneralRef(entity)) if in_cell && (in_v || (in_is && in_t)) => {
                    append_general_ref(&mut cell_text, &entity)?;
                }
                Ok(Event::CData(cdata)) if in_cell && (in_v || (in_is && in_t)) => {
                    cell_text.push_str(&cdata);
                }
                Ok(Event::Eof) => break,
                Err(_) => return Err(DecodeError::Unreadable),
                _ => {}
            }
        }

        if header.is_none() {
            return Err(DecodeError::Unreadable);
        }
        Ok(())
    }
}

/// A cell that carries no value: empty, or a string of white space only.
fn is_blank_cell(cell: &Cell) -> bool {
    match cell {
        Cell::Shared(text) => text.trim().is_empty(),
        Cell::Value(Value::String(text)) => text.trim().is_empty(),
        Cell::Value(value) => value.is_null(),
        Cell::Replaced(_) => true,
    }
}

fn append_general_ref(
    out: &mut String,
    entity: &quick_xml::events::BytesRef<'_>,
) -> Result<(), DecodeError> {
    if let Some(ch) = entity
        .resolve_char_ref()
        .map_err(|_| DecodeError::Unreadable)?
    {
        out.push(ch);
        return Ok(());
    }
    let name: &str = entity.as_ref();
    match name {
        "amp" => out.push('&'),
        "lt" => out.push('<'),
        "gt" => out.push('>'),
        "quot" => out.push('"'),
        "apos" => out.push('\''),
        _ => {
            out.push('&');
            out.push_str(name);
            out.push(';');
        }
    }
    Ok(())
}

impl Worksheet {
    /// What one cell holds; `None` when it holds nothing.
    fn decode_cell(
        &self,
        cell_type: &str,
        cell_style: Option<usize>,
        raw: &str,
    ) -> Result<Option<Cell>, DecodeError> {
        if cell_type == "s" {
            let index = raw.trim();
            if index.is_empty() {
                return Ok(None);
            }
            return index
                .parse::<usize>()
                .ok()
                .and_then(|index| self.shared_strings.get(index))
                .map(|text| Some(Cell::Shared(Arc::clone(text))))
                .ok_or_else(|| {
                    DecodeError::Damaged(
                        "a cell names a shared string the workbook does not have".to_owned(),
                    )
                });
        }
        let value = match cell_type {
            "inlineStr" | "str" => Value::String(raw.to_owned()),
            "b" => match raw.trim() {
                "1" | "true" | "TRUE" => Value::Bool(true),
                "0" | "false" | "FALSE" => Value::Bool(false),
                "" => Value::Null,
                _ => return Ok(Some(Cell::Replaced(NullReason::Unreadable))),
            },
            // A formula error, such as `#DIV/0!`: the cell holds it in the place of a value.
            "e" => return Ok(Some(Cell::Replaced(NullReason::Unreadable))),
            _ => self.number_cell(cell_style, raw),
        };
        Ok((!value.is_null()).then_some(Cell::Value(value)))
    }

    fn number_cell(&self, cell_style: Option<usize>, raw: &str) -> Value {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Value::Null;
        }
        if let Ok(num) = trimmed.parse::<f64>()
            && num.is_finite()
        {
            if cell_style.is_some_and(|s| self.date_styles.contains(&s))
                && let Some(iso) = excel_serial_to_iso(num, self.date1904)
            {
                return Value::String(iso);
            }
            // An integer is taken from its digits: a binary64 rounds it past 2^53.
            if let Ok(whole) = trimmed.parse::<i64>() {
                return Value::Number(whole.into());
            }
            if num.fract() == 0.0 && num >= i64::MIN as f64 && num < i64::MAX as f64 {
                return Value::Number((num as i64).into());
            }
            if let Some(n) = number_of_double(num) {
                return Value::Number(n);
            }
        }
        Value::String(raw.to_owned())
    }
}
