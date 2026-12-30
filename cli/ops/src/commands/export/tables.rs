//! The export of a destination that keeps its rows in database tables, such as a DuckDB file.

use super::*;
use clyote_core::commit::ExternalTableRef;
use clyote_core::destinations::{CommittedTable, CommittedTables};
use std::cell::Cell;

/// A committed stream of a destination that keeps its rows in tables.
struct TableStream {
    key: String,
    label: String,
    /// The pipeline that wrote the table, and where its commit pointer says the rows are.
    pipeline_id: String,
    target: ExternalTableRef,
    /// The columns of the table, as a JSON Schema.
    columns: serde_json::Value,
}

impl TableStream {
    fn committed(&self) -> CommittedTable<'_> {
        CommittedTable {
            pipeline_id: &self.pipeline_id,
            target: &self.target,
        }
    }
}

/// The export of a destination that keeps its rows in database tables: the same records, limits
/// and messages as for committed parts. `--out` writes one Parquet file for each stream.
pub(super) fn export_from_tables(
    loaded: &clyote_core::ValidatedConfiguration,
    (pipeline_id, pipelines): (&str, &[String]),
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let runtime = clyote_core::destinations::runtime(&loaded.destination_type)
        .ok_or_else(|| unsupported_destination(args, json, &loaded.destination_type))?;
    let path = runtime
        .control_database_path(loaded)
        .map(|path| path.display().to_string());
    let never = || match &args.stage {
        Some(stage) => stage_not_run(args, json, pipeline_id, stage),
        None => {
            let message = clyote_runtime::pipeline_arg::never_ran(
                &loaded.pipeline_id,
                path.as_deref(),
                Some(&args.pipeline),
            );
            emit_error(args, json, EXIT_FAILURE, PIPELINE_NOT_FOUND, Some(&message))
        }
    };
    let failed = |message: String| {
        emit_error(
            args,
            json,
            EXIT_NOT_STARTED,
            "storage_failed",
            Some(&message),
        )
    };
    let secrets = secret_backend;
    let mut tables = runtime
        .open_tables(loaded, &secrets)
        .map_err(failed)?
        .ok_or_else(never)?;

    // The stream key, the pipeline that wrote it, and where its rows are.
    let mut committed: Vec<(String, String, ExternalTableRef)> = Vec::new();
    for pipeline in pipelines {
        let store = tables.control();
        let Some(pointer_object) =
            store
                .read(&pointer_path(pipeline), READ_TIMEOUT)
                .map_err(|error| {
                    emit_error(
                        args,
                        json,
                        EXIT_NOT_STARTED,
                        operator_commit_error(&error),
                        None,
                    )
                })?
        else {
            continue;
        };
        super::super::check_contract(store, pipeline)
            .map_err(|code| emit_error(args, json, EXIT_NOT_STARTED, code, None))?;
        let pointer = parse_pointer_object(&pointer_object).map_err(|error| {
            emit_error(
                args,
                json,
                EXIT_FAILURE,
                operator_commit_error(&error),
                None,
            )
        })?;
        committed.extend(
            pointer
                .external_streams
                .into_iter()
                .map(|(key, view)| (key, pipeline.clone(), view.target)),
        );
    }
    if committed.is_empty() {
        return Err(never());
    }
    committed.sort_by_cached_key(|(key, _, _)| (stream_label(key), key.clone()));
    if let Some(requested) = args.stream.as_deref().filter(|_| args.stage.is_none()) {
        let keys: Vec<&str> = committed.iter().map(|(key, _, _)| key.as_str()).collect();
        let aliases: Vec<(&str, &str)> = committed
            .iter()
            .map(|(key, _, target)| (target.table.as_str(), key.as_str()))
            .collect();
        let wanted = requested_stream(args, json, requested, &keys, &aliases)?;
        committed.retain(|(key, _, _)| *key == wanted);
    }

    let mut selected = Vec::with_capacity(committed.len());
    for (key, pipeline_id, target) in committed {
        let asked = CommittedTable {
            pipeline_id: &pipeline_id,
            target: &target,
        };
        let columns = tables.schema(asked).map_err(failed)?.ok_or_else(|| {
            failed(format!(
                "The table {} is not in {} any more. Run the pipeline again to write it.",
                target.table,
                path.as_deref().unwrap_or("the database")
            ))
        })?;
        selected.push(TableStream {
            label: stream_label(&key),
            key,
            pipeline_id,
            target,
            columns,
        });
    }

    let done = match args.out.as_deref() {
        Some(out) => tables_to_directory(tables.as_mut(), &selected, out, args, json),
        None => tables_to_jsonl(tables.as_mut(), &selected, args, json),
    };
    // Said after the rows, on a failure too: what was written holds these numbers.
    for rounded in tables.rounded() {
        if json {
            eprintln!("{}", rounded.event());
        } else {
            let message = clyote_runtime::table::clean(&rounded.message());
            eprintln!("Warning: {message}");
        }
    }
    done
}

/// Every record of `stream`, page by page, to `each` until it returns `false`. A failure after
/// `printed` rows are out says that the output is not complete.
fn table_records(
    tables: &mut dyn CommittedTables,
    stream: &TableStream,
    args: &ExportArgs,
    json: bool,
    printed: &Cell<bool>,
    mut each: impl FnMut(&[serde_json::Value]) -> Result<bool, Exit>,
) -> Result<(), Exit> {
    let failed = |message: String| {
        let message = if printed.get() {
            format!("{message}; the output is not complete")
        } else {
            message
        };
        emit_error(
            args,
            json,
            EXIT_FAILURE,
            "export_decode_failed",
            Some(&message),
        )
    };
    let unreadable = || {
        failed(format!(
            "A row of the table {} does not fit its columns.",
            stream.target.table
        ))
    };
    let scan = tables.scan(stream.committed()).map_err(failed)?;
    let read = loop {
        let rows = match tables.page(scan) {
            Ok(Some(rows)) => rows,
            Ok(None) => break Ok(()),
            Err(message) => break Err(failed(message)),
        };
        if rows.is_empty() {
            continue;
        }
        let records = clyote_formats::physical_records_batch(&stream.columns, &rows)
            .and_then(|batch| clyote_formats::batch_records(&batch));
        let Ok(records) = records else {
            break Err(unreadable());
        };
        match each(&records) {
            Ok(true) => {}
            Ok(false) => break Ok(()),
            Err(exit) => break Err(exit),
        }
    };
    tables.close(scan);
    read
}

fn tables_to_jsonl(
    tables: &mut dyn CommittedTables,
    selected: &[TableStream],
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let mut stdout = BufWriter::new(io::stdout().lock());
    let mut emitted: usize = 0;
    let max_records = args
        .max_records
        .map_or(DEFAULT_MAX_RECORDS, NonZeroUsize::get);
    let per_stream = args
        .max_records
        .map_or(TABLE_STREAM_RECORDS, NonZeroUsize::get);
    // A database that counts a table by reading all of it is not asked: one row past the limit
    // says that there are more.
    let counted = tables.counts_cheaply();
    let mut streams = Vec::with_capacity(selected.len());
    for stream in selected {
        let total = if counted {
            Some(tables.rows(stream.committed()).map_err(|message| {
                emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "export_decode_failed",
                    Some(&message),
                )
            })?)
        } else {
            None
        };
        streams.push(StreamRows {
            label: stream.label.clone(),
            records: Vec::new(),
            printed: 0,
            total,
        });
    }

    let mut reader_gone = false;
    let printed = Cell::new(false);
    for (stream, shown) in selected.iter().zip(&mut streams) {
        let limit = if args.table {
            emitted.saturating_add(per_stream)
        } else {
            max_records
        };
        if emitted >= limit && counted {
            break;
        }
        let mut more = false;
        table_records(tables, stream, args, json, &printed, |records| {
            for record in records {
                if emitted >= limit {
                    more = true;
                    break;
                }
                if args.table {
                    shown.records.push(record.clone());
                } else if let Err(error) = serde_json::to_writer(&mut stdout, record)
                    .map_err(io::Error::from)
                    .and_then(|()| writeln!(&mut stdout))
                {
                    if clyote_runtime::result::reader_closed(&error) {
                        reader_gone = true;
                        return Ok(false);
                    }
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_FAILURE,
                        "export_output_failed",
                        Some("Could not write JSON Lines to standard output."),
                    ));
                }
                emitted += 1;
                shown.printed += 1;
                printed.set(!args.table);
            }
            Ok(if counted { emitted < limit } else { !more })
        })?;
        // A stream that was read to its end has as many rows as were printed.
        if !counted && !more {
            shown.total = Some(shown.printed);
        }
        // A reader that closed the pipe asked for no more rows: the export ends.
        if reader_gone {
            return reader_left(args, json);
        }
    }
    // Every row is read: whoever takes the output slowly holds no run back.
    tables.release();
    finish_rows(stdout, &streams, args, json)
}

fn tables_to_directory(
    tables: &mut dyn CommittedTables,
    selected: &[TableStream],
    out: &Path,
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    check_output_root(out, args, json)?;
    let mut plan = Vec::with_capacity(selected.len());
    for stream in selected {
        let directory = stream_directory(out, &stream.key, &stream.label, None, args, json)?;
        let target = directory.join("part-00000000.parquet");
        if fs::symlink_metadata(&target).is_ok() {
            return Err(output_exists(args, json, &target));
        }
        plan.push((stream, directory, target));
    }

    let mut created: Vec<PathBuf> = Vec::new();
    let mut reports = Vec::with_capacity(plan.len());
    let (mut total_bytes, mut total_records) = (0_u64, 0_u64);
    for (stream, directory, target) in &plan {
        let written = write_table(tables, stream, directory, target, &mut created, args, json);
        let (bytes, records) = match written {
            Ok(written) => written,
            Err(exit) => {
                for path in &created {
                    let _ = fs::remove_file(path);
                }
                return Err(exit);
            }
        };
        total_bytes = total_bytes.saturating_add(bytes);
        total_records = total_records.saturating_add(records);
        reports.push(serde_json::json!({
            "stream": stream.label,
            "stream_key": stream.key,
            "directory": directory.display().to_string(),
            "format": "parquet",
            "parts": 1,
            "bytes": bytes,
            "records": records,
            "files": [target.display().to_string()],
        }));
    }
    tables.release();
    let totals = (plan.len() as u64, total_bytes, total_records);
    say_exported(out, &reports, totals, args, json);
    Ok(ExitCode::from(EXIT_SUCCESS))
}

/// Writes the rows of `stream` as the Parquet file `target`; returns its bytes and rows.
fn write_table(
    tables: &mut dyn CommittedTables,
    stream: &TableStream,
    directory: &Path,
    target: &Path,
    created: &mut Vec<PathBuf>,
    args: &ExportArgs,
    json: bool,
) -> Result<(u64, u64), Exit> {
    let failed = |message: String| {
        emit_error(
            args,
            json,
            EXIT_FAILURE,
            "export_output_failed",
            Some(&message),
        )
    };
    let unwritten = || failed(format!("Could not write file {}.", target.display()));
    fs::create_dir_all(directory).map_err(|error| {
        failed(format!(
            "Could not create directory {}: {error}.",
            directory.display()
        ))
    })?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                output_exists(args, json, target)
            } else {
                failed(format!(
                    "Could not create file {}: {error}.",
                    target.display()
                ))
            }
        })?;
    created.push(target.to_owned());
    let mut writer = clyote_formats::TableParquet::new(BufWriter::new(file), &stream.columns)
        .map_err(|_| unwritten())?;
    let mut records = 0_u64;
    // A file that was not finished is removed, so nothing of it is left to call incomplete.
    table_records(tables, stream, args, json, &Cell::new(false), |page| {
        records += page.len() as u64;
        let batch = clyote_formats::physical_records_batch(&stream.columns, page)
            .map_err(|_| unwritten())?;
        writer.write(&batch).map_err(|_| unwritten())?;
        Ok(true)
    })?;
    writer.finish().map_err(|_| unwritten())?;
    let bytes = fs::metadata(target).map_err(|_| unwritten())?.len();
    Ok((bytes, records))
}
