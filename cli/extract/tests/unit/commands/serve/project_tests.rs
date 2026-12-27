//! The shape of a serve project, read without loading the documents it lists.
use super::*;

fn document(yaml: &str) -> Map<String, Value> {
    match serde_saphyr::from_str::<Value>(yaml).unwrap() {
        Value::Object(map) => map,
        other => panic!("not a mapping: {other}"),
    }
}

fn codes(failure: ValidationFailure) -> Vec<(&'static str, String)> {
    failure
        .0
        .into_iter()
        .map(|diagnostic| (diagnostic.code, diagnostic.path))
        .collect()
}

const MINIMAL: &str = "api_version: clyote/v1
kind: serve
limits: {max_concurrent_runs: 2}
pipelines:
  - pipeline: a/pipeline.yaml
";

#[test]
fn a_minimal_project_takes_the_defaults() {
    let (limits, classes, listed) = parse(&document(MINIMAL), Path::new("/srv")).unwrap();
    assert_eq!(
        limits,
        ProcessLimits {
            max_concurrent_runs: 2,
            memory_bytes: None,
            shutdown: Duration::from_secs(DEFAULT_SHUTDOWN_SECONDS),
        }
    );
    assert_eq!(classes, BTreeMap::from([(DEFAULT_CLASS.to_owned(), 2)]));
    assert_eq!(
        listed,
        [ListedEntry {
            pipeline: PathBuf::from("/srv/a/pipeline.yaml"),
            class: DEFAULT_CLASS.to_owned(),
            sha256: None,
            after: None,
            stage: None,
            catch_up: None,
        }]
    );
}

// There is one sensible value for a project that says nothing: one run at a time.
#[test]
fn a_project_without_limits_runs_one_at_a_time() {
    for yaml in [
        MINIMAL.replace("limits: {max_concurrent_runs: 2}\n", ""),
        MINIMAL.replace("{max_concurrent_runs: 2}", "{shutdown_seconds: 9}"),
    ] {
        let (limits, classes, _) = parse(&document(&yaml), Path::new("")).unwrap();
        assert_eq!(limits.max_concurrent_runs, 1, "{yaml}");
        assert_eq!(classes[DEFAULT_CLASS], 1, "{yaml}");
    }
}

#[test]
fn classes_limits_and_pins_are_read() {
    let pin = "AB".repeat(32);
    let yaml = format!(
        "api_version: clyote/v1
kind: serve
limits: {{max_concurrent_runs: 4, memory_bytes: 1073741824, shutdown_seconds: 60}}
classes: {{backfill: {{max_concurrent_runs: 1}}}}
pipelines:
  - pipeline: a.yaml
  - pipeline: b.yaml
    class: backfill
    sha256: {pin}
"
    );
    let (limits, classes, listed) = parse(&document(&yaml), Path::new("")).unwrap();
    assert_eq!(limits.memory_bytes, Some(1 << 30));
    assert_eq!(limits.shutdown, Duration::from_secs(60));
    assert_eq!(classes["backfill"], 1);
    assert_eq!(classes[DEFAULT_CLASS], 4);
    assert_eq!(listed[1].class, "backfill");
    assert_eq!(
        listed[1].sha256.as_deref(),
        Some(pin.to_ascii_lowercase().as_str())
    );
}

#[test]
fn a_wrong_shape_is_refused_at_its_path() {
    let cases = [
        (MINIMAL.replace("kind: serve", "kind: pipeline"), "/kind"),
        (
            MINIMAL.replace("api_version: clyote/v1", "api_version: clyote/v2"),
            "/api_version",
        ),
        (format!("{MINIMAL}schedule: '* * * * *'\n"), "/schedule"),
        (
            MINIMAL.replace("{max_concurrent_runs: 2}", "{max_concurrent_runs: 0}"),
            "/limits/max_concurrent_runs",
        ),
        (
            MINIMAL.replace("{max_concurrent_runs: 2}", "{max_concurrent_runs: 65}"),
            "/limits/max_concurrent_runs",
        ),
        (
            MINIMAL.replace(
                "{max_concurrent_runs: 2}",
                "{max_concurrent_runs: 2, shutdown_seconds: 3601}",
            ),
            "/limits/shutdown_seconds",
        ),
        (
            MINIMAL.replace("{max_concurrent_runs: 2}", "{runs: 2}"),
            "/limits/runs",
        ),
        (
            MINIMAL.replace("  - pipeline: a/pipeline.yaml\n", ""),
            "/pipelines",
        ),
        (
            MINIMAL.replace("pipeline: a/pipeline.yaml", "{pipeline: a.yaml, every: 30}"),
            "/pipelines/0/every",
        ),
        (
            MINIMAL.replace(
                "pipeline: a/pipeline.yaml",
                "{pipeline: a.yaml, sha256: abc}",
            ),
            "/pipelines/0/sha256",
        ),
        (
            MINIMAL.replace("pipeline: a/pipeline.yaml", "{pipeline: a.yaml, after: ''}"),
            "/pipelines/0/after",
        ),
        (
            MINIMAL.replace(
                "pipeline: a/pipeline.yaml",
                "{pipeline: a.yaml, after: [b]}",
            ),
            "/pipelines/0/after",
        ),
    ];
    for (yaml, path) in cases {
        let failure = parse(&document(&yaml), Path::new("")).err().unwrap();
        assert_eq!(codes(failure), [(SHAPE, path.to_owned())], "{yaml}");
    }
}

#[test]
fn a_class_above_the_process_cap_or_an_unknown_class_is_refused() {
    let over = MINIMAL.replace(
        "pipelines:",
        "classes: {backfill: {max_concurrent_runs: 3}}\npipelines:",
    );
    let failure = parse(&document(&over), Path::new("")).err().unwrap();
    assert_eq!(
        codes(failure),
        [("CLY-SERVE-CLASS-INVALID", "/classes/backfill".to_owned())]
    );
    let badly_named = MINIMAL.replace(
        "pipelines:",
        "classes: {Backfill: {max_concurrent_runs: 1}}\npipelines:",
    );
    let failure = parse(&document(&badly_named), Path::new("")).err().unwrap();
    assert_eq!(failure.0[0].code, "CLY-SERVE-CLASS-INVALID");
    let unknown = MINIMAL.replace(
        "pipeline: a/pipeline.yaml",
        "{pipeline: a.yaml, class: backfill}",
    );
    let failure = parse(&document(&unknown), Path::new("")).err().unwrap();
    assert_eq!(
        codes(failure),
        [("CLY-SERVE-CLASS-UNKNOWN", "/pipelines/0/class".to_owned())]
    );
}

#[test]
fn a_missing_or_unreadable_file_is_refused_as_a_file_that_cannot_be_read() {
    let load: &Loader = &|_| unreachable!("nothing is listed");
    let failure = read(
        Path::new("/nonexistent/serve.yaml"),
        load,
        &ResourceArgs::default(),
    )
    .err()
    .unwrap();
    assert_eq!(failure.0[0].code, "CLY-FILE-READ");
    assert_eq!(
        failure.0[0].message,
        "There is no file at `/nonexistent/serve.yaml`."
    );
}

#[test]
fn after_is_read_from_its_entry() {
    let yaml = MINIMAL.replace(
        "pipeline: a/pipeline.yaml",
        "{pipeline: derived.yaml, after: raw}",
    );
    let (_, _, listed) = parse(&document(&yaml), Path::new("")).unwrap();
    assert_eq!(listed[0].after.as_deref(), Some("raw"));
}

/// A `clyote-transform` entry, which needs no loaded configuration, on its own timer or after `after`.
fn transform_entry(id: &str, after: Option<&str>) -> ProjectEntry {
    ProjectEntry {
        pipeline: PathBuf::from(format!("{id}.yaml")),
        class: DEFAULT_CLASS.to_owned(),
        sha256: None,
        runner: EntryRunner::Transform(TransformEntry {
            pipeline_id: id.to_owned(),
            stage: id.to_owned(),
            pipeline_sha256: "00".repeat(32),
        }),
        trigger: after.map_or(
            Trigger::Every {
                cadence: Duration::from_secs(60),
                phase: Duration::ZERO,
            },
            |after| Trigger::After(after.to_owned()),
        ),
        catch_up: None,
    }
}

fn chain_codes(entries: Vec<ProjectEntry>) -> Vec<(&'static str, String)> {
    let project = ServeProject {
        limits: ProcessLimits {
            max_concurrent_runs: 2,
            memory_bytes: None,
            shutdown: Duration::from_secs(DEFAULT_SHUTDOWN_SECONDS),
        },
        classes: BTreeMap::from([(DEFAULT_CLASS.to_owned(), 2)]),
        entries,
    };
    let mut errors = Vec::new();
    check_entries(&project, &mut errors);
    codes(ValidationFailure(errors))
}

#[test]
fn a_chain_of_three_after_links_is_accepted() {
    let found = chain_codes(vec![
        transform_entry("raw", None),
        transform_entry("derived", Some("raw")),
        transform_entry("enriched", Some("derived")),
        transform_entry("report", Some("enriched")),
        transform_entry("other-derived", Some("raw")),
    ]);
    assert_eq!(found, []);
}

#[test]
fn an_unknown_a_looping_or_a_too_long_chain_is_refused() {
    assert_eq!(
        chain_codes(vec![transform_entry("derived", Some("raw"))]),
        [("CLY-SERVE-AFTER-UNKNOWN", "/pipelines/0/after".to_owned())]
    );
    assert_eq!(
        chain_codes(vec![transform_entry("derived", Some("derived"))]),
        [("CLY-SERVE-AFTER-CYCLE", "/pipelines/0/after".to_owned())]
    );
    assert_eq!(
        chain_codes(vec![
            transform_entry("a", Some("b")),
            transform_entry("b", Some("a")),
        ]),
        [
            ("CLY-SERVE-AFTER-CYCLE", "/pipelines/0/after".to_owned()),
            ("CLY-SERVE-AFTER-CYCLE", "/pipelines/1/after".to_owned()),
        ]
    );
    assert_eq!(
        chain_codes(vec![
            transform_entry("raw", None),
            transform_entry("one", Some("raw")),
            transform_entry("two", Some("one")),
            transform_entry("three", Some("two")),
            transform_entry("four", Some("three")),
        ]),
        [(
            "CLY-SERVE-AFTER-DEPTH-EXCEEDED",
            "/pipelines/4/after".to_owned()
        )]
    );
}

#[test]
fn chain_depth_counts_the_links_to_a_timed_pipeline() {
    let upstream = BTreeMap::from([("b", "a"), ("c", "b")]);
    assert_eq!(chain_depth("a", &upstream), Some(0));
    assert_eq!(chain_depth("c", &upstream), Some(2));
    assert_eq!(chain_depth("x", &BTreeMap::from([("x", "x")])), None);
}

/// An entry that names a stage is read, not loaded: the loader is never called, and its ID, digest
/// and cadence come from the document itself.
#[test]
fn a_transform_pipeline_is_read_without_the_loader() {
    let dir = std::env::temp_dir().join(format!("clyote-serve-project-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pipeline = dir.join("derived.yaml");
    let text = "api_version: clyote/v1\nkind: pipeline\nid: example-derived\nschedule: \"* * * * *\"\ninterval_seconds: 30\nsource:\n  manifest: origin\ndestination:\n  manifest: local\n  config:\n    path: out\n    format: parquet\nstreams:\n  - name: items\n    sync_mode: incremental\ntransform:\n  example-stage:\n    inputs: [{stream: items}]\n";
    let stage = || Some("example-stage".to_owned());
    std::fs::write(&pipeline, text).unwrap();
    let load: &Loader = &|_| unreachable!("a transform pipeline is not loaded");
    let (runner, trigger) = load_entry(0, &pipeline, None, stage(), load).unwrap();
    let EntryRunner::Transform(transform) = runner else {
        panic!("a transform pipeline runs in `clyote transform`");
    };
    assert_eq!(transform.pipeline_id, "example-stage");
    assert_eq!(
        transform.pipeline_sha256,
        clyote_core::digest::sha256_hex(text.as_bytes())
    );
    assert_eq!(
        trigger,
        Trigger::Every {
            cadence: Duration::from_secs(30),
            phase: Duration::ZERO
        }
    );
    let (_, trigger) = load_entry(0, &pipeline, Some("raw".into()), stage(), load).unwrap();
    assert_eq!(trigger, Trigger::After("raw".into()));
    std::fs::write(&pipeline, text.replace("example-derived", "Not An Id")).unwrap();
    let failure = load_entry(3, &pipeline, None, stage(), load).err().unwrap();
    assert_eq!(
        codes(failure),
        [(TRANSFORM_INVALID, "/pipelines/3".to_owned())]
    );
    std::fs::write(
        &pipeline,
        text.replace("interval_seconds: 30", "interval_seconds: 7"),
    )
    .unwrap();
    let failure = load_entry(1, &pipeline, None, stage(), load).err().unwrap();
    assert_eq!(
        codes(failure),
        [(
            "CLY-INTERVAL-SECONDS-INVALID",
            "/pipelines/1/interval_seconds".to_owned()
        )]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_entry_that_names_a_stage_runs_that_stage_of_an_extraction() {
    let dir = std::env::temp_dir().join(format!("clyote-serve-stage-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pipeline = dir.join("pokemon.yaml");
    let text = "api_version: clyote/v1\nkind: pipeline\nid: pokemon\ninterval_seconds: 60\nsource: source.yaml\ndestination: destination.yaml\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\ntransform:\n  pokemon-transform:\n    inputs: [{stream: pokemon}]\n";
    std::fs::write(&pipeline, text).unwrap();
    let load: &Loader = &|_| unreachable!("a stage is not loaded by the process");
    let (runner, trigger) = load_entry(
        0,
        &pipeline,
        Some("pokemon".into()),
        Some("pokemon-transform".into()),
        load,
    )
    .unwrap();
    let EntryRunner::Transform(transform) = runner else {
        panic!("a stage runs in `clyote transform`");
    };
    assert_eq!(transform.pipeline_id, "pokemon-transform");
    assert_eq!(transform.stage, "pokemon-transform");
    assert_eq!(trigger, Trigger::After("pokemon".into()));
    assert_eq!(
        transform_stage_id(&pipeline, "pokemon-transform").as_deref(),
        Some("pokemon-transform")
    );
    // A stage the Pipeline does not hold is refused at the entry's stage.
    let failure = load_entry(2, &pipeline, None, Some("nope".into()), load)
        .err()
        .unwrap();
    assert_eq!(
        codes(failure),
        [("CLY-STAGE-NOT-FOUND", "/pipelines/2/stage".to_owned())]
    );
}

#[test]
fn a_stage_key_is_read_from_its_entry() {
    let listed = parse(
        &document(
            "api_version: clyote/v1\nkind: serve\nlimits: {max_concurrent_runs: 2}\npipelines:\n  - {pipeline: a.yaml, stage: a-transform, after: a}\n",
        ),
        Path::new("/srv"),
    )
    .unwrap()
    .2;
    assert_eq!(listed[0].stage.as_deref(), Some("a-transform"));
}

#[test]
fn catch_up_seconds_is_read_from_its_entry_within_its_bounds() {
    let entry = |keys: &str| {
        MINIMAL.replace(
            "pipeline: a/pipeline.yaml",
            &format!("{{pipeline: a.yaml, {keys}}}"),
        )
    };
    for seconds in [1, 604_800] {
        let yaml = entry(&format!("catch_up_seconds: {seconds}"));
        let (_, _, listed) = parse(&document(&yaml), Path::new("")).unwrap();
        assert_eq!(listed[0].catch_up, Some(Duration::from_secs(seconds)));
    }
    for keys in [
        "catch_up_seconds: 0",
        "catch_up_seconds: 604801",
        "catch_up_seconds: '60'",
        "catch_up_seconds: 60, after: b",
    ] {
        let failure = parse(&document(&entry(keys)), Path::new("")).err().unwrap();
        assert_eq!(
            codes(failure),
            [(SHAPE, "/pipelines/0/catch_up_seconds".to_owned())],
            "{keys}"
        );
    }
}

#[test]
fn a_timer_follows_every_schedule_that_fires() {
    let zoned = serde_json::json!({
        "schedule": "0 9 * * 1-5",
        "schedule_time_zone": "America/Sao_Paulo",
    });
    assert_eq!(
        timer(&zoned, None).unwrap(),
        Trigger::Calendar(Calendar::parse(Some("0 9 * * 1-5"), Some("America/Sao_Paulo")).unwrap())
    );
    let interval = serde_json::json!({"schedule": "* * * * *"});
    assert_eq!(
        timer(&interval, Some(30)).unwrap(),
        Trigger::Every {
            cadence: Duration::from_secs(30),
            phase: Duration::ZERO
        }
    );
    let never = timer(&serde_json::json!({"schedule": "0 0 31 2 *"}), None).unwrap_err();
    assert_eq!(never.code, "CLY-SERVE-CADENCE-UNSUPPORTED");
    let unknown = serde_json::json!({
        "schedule": "* * * * *",
        "schedule_time_zone": "Nowhere/Town",
    });
    let unknown = timer(&unknown, None).unwrap_err();
    assert_eq!(
        (unknown.code, unknown.path.as_str()),
        ("CLY-SCHEDULE-TIME-ZONE-INVALID", "/schedule_time_zone")
    );
    let alone = serde_json::json!({"schedule_time_zone": "UTC"});
    assert_eq!(
        timer(&alone, None).unwrap_err().code,
        "CLY-SCHEDULE-TIME-ZONE-INVALID"
    );
}

#[test]
fn the_time_zone_of_a_stage_entry_is_checked_at_its_entry() {
    let dir = std::env::temp_dir().join(format!("clyote-serve-zone-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pipeline = dir.join("orders.yaml");
    let text = "api_version: clyote/v1\nkind: pipeline\nid: orders\nschedule: \"0 9 * * *\"\nschedule_time_zone: Europe/Lisbon\nsource: source.yaml\ndestination: destination.yaml\nstreams:\n  - name: orders\n    sync_mode: full_refresh\ntransform:\n  orders-transform:\n    inputs: [{stream: orders}]\n";
    let load: &Loader = &|_| unreachable!("a stage is not loaded by the process");
    let read = |text: &str| {
        std::fs::write(&pipeline, text).unwrap();
        load_entry(1, &pipeline, None, Some("orders-transform".into()), load)
            .map(|(_, trigger)| trigger)
    };
    assert_eq!(
        read(text).unwrap(),
        Trigger::Calendar(Calendar::parse(Some("0 9 * * *"), Some("Europe/Lisbon")).unwrap())
    );
    let refused = [(
        "CLY-SCHEDULE-TIME-ZONE-INVALID",
        "/pipelines/1/schedule_time_zone".to_owned(),
    )];
    let unknown = text.replace("Europe/Lisbon", "Europe/Nowhere");
    assert_eq!(codes(read(&unknown).err().unwrap()), refused);
    let both = text.replace(
        "source: source.yaml",
        "interval_seconds: 3600\nsource: s.yaml",
    );
    assert_eq!(codes(read(&both).err().unwrap()), refused);
    let never = text.replace("0 9 * * *", "0 0 30 2 *");
    assert_eq!(
        codes(read(&never).err().unwrap()),
        [("CLY-SERVE-CADENCE-UNSUPPORTED", "/pipelines/1".to_owned())]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_report_says_each_timer_and_its_next_runs() {
    let every = transform_entry("every", None);
    let mut weekdays = transform_entry("weekdays", None);
    weekdays.trigger =
        Trigger::Calendar(Calendar::parse(Some("0 9 * * 1-5"), Some("America/Sao_Paulo")).unwrap());
    weekdays.catch_up = Some(Duration::from_secs(3_600));
    let mut quarterly = transform_entry("quarterly", None);
    quarterly.trigger = Trigger::Calendar(Calendar::parse(None, None).unwrap());
    let project = ServeProject {
        limits: ProcessLimits {
            max_concurrent_runs: 2,
            memory_bytes: None,
            shutdown: Duration::from_secs(DEFAULT_SHUTDOWN_SECONDS),
        },
        classes: BTreeMap::from([(DEFAULT_CLASS.to_owned(), 2)]),
        entries: vec![
            every,
            weekdays,
            quarterly,
            transform_entry("derived", Some("every")),
        ],
    };
    // A Friday, at 09:00 in São Paulo.
    let now = DateTime::parse_from_rfc3339("2026-12-25T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let report = report(&project, now);
    let keys = [
        "cadence_seconds",
        "phase_seconds",
        "schedule",
        "schedule_time_zone",
        "next_runs",
        "catch_up_seconds",
    ];
    let timers: Vec<Vec<Value>> = report["pipelines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| keys.iter().map(|key| entry[*key].clone()).collect())
        .collect();
    let expected = serde_json::json!([
        [
            60,
            0,
            null,
            null,
            [
                "2026-12-25T12:01:00Z",
                "2026-12-25T12:02:00Z",
                "2026-12-25T12:03:00Z"
            ],
            null
        ],
        [
            null,
            null,
            "0 9 * * 1-5",
            "America/Sao_Paulo",
            [
                "2026-12-28T12:00:00Z",
                "2026-12-29T12:00:00Z",
                "2026-12-30T12:00:00Z"
            ],
            3600
        ],
        [
            900,
            0,
            "*/15 * * * *",
            "UTC",
            [
                "2026-12-25T12:15:00Z",
                "2026-12-25T12:30:00Z",
                "2026-12-25T12:45:00Z"
            ],
            null
        ],
        [null, null, null, null, null, null],
    ]);
    assert_eq!(serde_json::json!(timers), expected);
}
