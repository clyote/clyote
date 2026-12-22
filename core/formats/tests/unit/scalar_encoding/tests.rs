use super::*;

#[test]
fn timestamp_and_time_results_are_unchanged() {
    // (text, parse_timestamp, parse_time), captured before `clyote_core::time`.
    const GOLDEN: &[(&str, Option<i64>, Option<i64>)] = &[
        ("2026-09-29T08:00:00Z", Some(1_790_668_800_000_000), None),
        (
            "2026-09-29T10:00:00+02:00",
            Some(1_790_668_800_000_000),
            None,
        ),
        ("2026-09-29T08:00:00", Some(1_790_668_800_000_000), None),
        (
            "2026-09-29 08:00:00.250000",
            Some(1_790_668_800_250_000),
            None,
        ),
        ("2026-09-29T08:00:00.25", Some(1_790_668_800_250_000), None),
        ("2026-09-29", None, None),
        ("12:30:00", None, Some(45_000_000_000)),
        ("12:30:00.5", None, Some(45_000_500_000)),
        ("12:30:00+02:00", None, Some(37_800_000_000)),
        ("not a time", None, None),
        ("", None, None),
        ("24:00:00", None, None),
        ("2026-02-30T00:00:00", None, None),
    ];
    let mut mismatches = Vec::new();
    for (text, timestamp, time) in GOLDEN {
        let actual = (parse_timestamp(text), parse_time(text));
        if actual != (*timestamp, *time) {
            mismatches.push(format!("{text:?}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));
}

/// The mapper writes a date or time as null only when the encoder cannot read it, so a text a
/// file destination wrote is still written.
#[test]
fn the_mapper_keeps_every_date_and_time_text_the_encoder_reads() {
    use clyote_core::mapping::{Mapper, RecordContext};
    use serde_json::{Value, json};

    let mapper = Mapper::compile_with_metadata(
        &json!({"type": "object", "properties": {
            "day": {"type": "string", "format": "date"},
            "at": {"type": "string", "format": "time"},
            "seen": {"type": "string", "format": "date-time"}
        }}),
        "jsonl",
    )
    .unwrap();
    let context = RecordContext {
        pipeline_id: "pipeline".into(),
        stream_key: "items".into(),
        record_offset: 0,
        generation_id: 1,
        run_id: "run".into(),
        attempt_id: "attempt".into(),
        extracted_at: chrono::Utc::now(),
        loaded_at: chrono::Utc::now(),
    };
    for text in [
        "2026-09-29",
        "2026-09-29T08:00:00Z",
        "2026-09-29t08:00:00z",
        "2026-09-29T10:00:00+02:00",
        "2026-09-29T08:00:00+0000",
        "2026-09-29T08:00:00",
        "2026-09-29 08:00:00.250000",
        "08:00:00",
        "08:00:00.5",
        "10:00:00+02:00",
        "29/09/2026",
        "",
    ] {
        let record = json!({"day": text, "at": text, "seen": text});
        let mapped = mapper
            .map_record_with_context(0, 0, &record, &context, &[])
            .unwrap();
        for (column, read) in [
            ("day", parse_date(text).is_some()),
            ("at", parse_time(text).is_some()),
            ("seen", parse_timestamp(text).is_some()),
        ] {
            assert_eq!(
                mapped.get(column).and_then(Value::as_str),
                read.then_some(text),
                "{column} {text:?}"
            );
        }
        crate::parquet_encoding::physical_records_batch(mapper.format_schema(), &[mapped]).unwrap();
    }
}
