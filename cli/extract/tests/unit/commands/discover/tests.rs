use super::{DiscoverArgs, stream_lines};
use clap::Parser;
use clyote_core::execution::PipelineLimits;
use std::time::Duration;

#[derive(clap::Parser)]
struct Cli {
    #[command(flatten)]
    args: DiscoverArgs,
}

#[test]
fn probe_limits_default_and_pipeline_override_fill_all_nine_fields() {
    let limits = clyote_runtime::limits::probe_limits(&PipelineLimits::default());
    assert_eq!(limits.requests, 100);
    assert_eq!(limits.pages, 100);
    assert_eq!(limits.records, 100_000);
    assert_eq!(limits.response_bytes, 8_388_608);
    assert_eq!(limits.total_bytes, 67_108_864);
    assert_eq!(limits.partitions, 1000);
    assert_eq!(limits.retries, 20);
    assert_eq!(limits.retry_delay, Duration::from_secs(30));
    assert_eq!(limits.elapsed, Duration::from_secs(60));

    let pipeline = PipelineLimits {
        requests: Some(7),
        pages: Some(8),
        records: Some(9),
        response_bytes: Some(10),
        total_bytes: Some(11),
        partitions: Some(12),
        retries: Some(13),
        retry_delay_seconds: Some(14),
        deadline_seconds: Some(15),
    };
    let limits = clyote_runtime::limits::probe_limits(&pipeline);
    assert_eq!(limits.requests, 7);
    assert_eq!(limits.pages, 8);
    assert_eq!(limits.records, 9);
    assert_eq!(limits.response_bytes, 10);
    assert_eq!(limits.total_bytes, 11);
    assert_eq!(limits.partitions, 12);
    assert_eq!(limits.retries, 13);
    assert_eq!(limits.retry_delay, Duration::from_secs(14));
    assert_eq!(limits.elapsed, Duration::from_secs(15));
}

#[test]
fn discover_refuses_removed_limit_flags() {
    for (flag, _) in clyote_runtime::limits::REMOVED_LIMIT_FLAGS {
        assert!(
            Cli::try_parse_from(["clyote", flag, "10"]).is_err(),
            "{flag} must be refused"
        );
    }
}

#[test]
fn at_a_terminal_the_streams_are_a_table() {
    let catalog = serde_json::json!({"streams": [{
        "name": "pokemon",
        "namespace": null,
        "supported_sync_modes": ["full_refresh"],
        "primary_key": [["id"], ["owner", "login"]],
        "cursor_field": null,
        "json_schema": {"properties": {"name": {}, "url": {}}},
    }]});
    assert_eq!(
        stream_lines(&catalog),
        [
            "STREAM   SYNC MODES    PRIMARY KEY      CURSOR  FIELDS",
            "pokemon  full_refresh  id, owner.login  -       2",
        ]
    );
}
