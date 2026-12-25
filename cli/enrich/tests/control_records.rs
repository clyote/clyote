//! A `clyote enrich` stage whose `control` block names another place: what `enrich` keeps is
//! there, nothing of it is written beside the data, and what a release before 0.4.2 left beside
//! the data is still used, so no answer is paid for twice and a spent limit stays spent. Amazon
//! S3 is an in-memory loopback double; the PostgreSQL test needs a disposable server.
#![cfg(feature = "s3")]

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "../../extract/tests/support/object_doubles.rs"]
mod object_doubles;
#[path = "support/responder.rs"]
mod responder;

use std::path::Path;

use fixture::{Memo, Ops, Settings, World};
use object_doubles::FakeS3;
use responder::{Script, generate_calls};
use serde_json::{Value, json};

/// What one transcription of the fake bills.
const PAID: u64 = responder::INPUT_TOKENS + responder::OUTPUT_TOKENS;
/// Where `enrich` keeps its records, under a bucket or in a database, with no prefix.
const RECORDS: &str = "_clyote/control/enrich/";

/// The destination of a stage: its data in `bucket`, its records where `control` says.
fn destination(s3: &FakeS3, bucket: &str, control: &str) -> String {
    format!(
        "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {}\n    allow_insecure_loopback: true\n    format: parquet\n    control:\n{control}",
        s3.endpoint()
    )
}

fn control_bucket(s3: &FakeS3, bucket: &str) -> String {
    format!(
        "      type: s3\n      bucket: {bucket}\n      region: us-east-1\n      endpoint: {}\n      allow_insecure_loopback: true\n",
        s3.endpoint()
    )
}

fn settings(id: &str, endpoint: &str, destination: String) -> Settings {
    let mut settings = Settings::new(id, endpoint);
    settings.ops = Ops::TranscriptOnly;
    settings.max_concurrency = 1;
    settings.destination = Some(destination);
    settings
}

fn run(world: &World, pipeline: &Path, key: &str) -> (Option<i32>, Value, String) {
    let output = world
        .enrich(&["run", "--json", "--idempotency-key", key], pipeline)
        .envs([
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ])
        .output()
        .expect("run clyote enrich");
    fixture::parsed(output)
}

fn starting(s3: &FakeS3, start: &str) -> Vec<String> {
    s3.keys()
        .into_iter()
        .filter(|key| key.starts_with(start))
        .collect()
}

/// The record of spend a release before 0.4.2 left beside the data of the stage `id` today.
fn spend_before(s3: &FakeS3, bucket: &str, id: &str, tokens: u64) {
    let today = chrono::Utc::now().date_naive();
    s3.put(
        bucket,
        &format!("{RECORDS}{id}/spend/dt={today}/attempt-before.json"),
        json!({"usd": 0.001, "tokens": tokens})
            .to_string()
            .into_bytes(),
    );
}

fn location(s3: &FakeS3, bucket: &str, id: &str) -> Value {
    let bytes = s3
        .get(bucket, &format!("_clyote/location/{id}/place.json"))
        .expect("the record of where the control records are");
    serde_json::from_slice(&bytes).expect("a JSON record")
}

#[test]
fn a_stage_keeps_its_records_in_the_control_bucket_and_reads_those_left_beside_the_data() {
    let world = World::new("control-bucket");
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (fake, _) = responder::start(Script::default());
    let s3 = FakeS3::start();

    let first = settings(
        "surveys-control",
        &fake.endpoint,
        destination(&s3, "stage-one", &control_bucket(&s3, "records-one")),
    );
    let pipeline = world.write_pipeline(&first);
    let (code, result, stderr) = run(&world, &pipeline, "first-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 2, "{result}");
    assert_eq!(generate_calls(&fake), 2);
    let cached = starting(&s3, &format!("records-one/{RECORDS}shared/cache/"));
    assert_eq!(cached.len(), 2, "{:?}", s3.keys());
    for area in ["spend", "stats"] {
        let start = format!("records-one/{RECORDS}surveys-control/{area}/");
        assert!(
            !starting(&s3, &start).is_empty(),
            "{start}: {:?}",
            s3.keys()
        );
    }
    let beside = starting(&s3, &format!("stage-one/{RECORDS}"));
    assert!(beside.is_empty(), "records beside the data: {beside:?}");
    // A release that would look beside the data is refused: the record is of version 2.
    assert_eq!(location(&s3, "stage-one", "surveys-control")["version"], 2);

    // Another stage, as 0.4.0 left it: the same answers and its spend beside its data.
    for key in &cached {
        let (_, name) = key.split_once('/').expect("a bucket and a name");
        let body = s3.get("records-one", name).expect("the entry");
        s3.put("stage-two", name, body);
    }
    spend_before(&s3, "stage-two", "surveys-carried", 2 * PAID);
    let mut second = settings(
        "surveys-carried",
        &fake.endpoint,
        destination(&s3, "stage-two", &control_bucket(&s3, "records-two")),
    );
    // Room for one call more than nothing, and none after what was spent before: a call
    // reserves about 8,300 tokens.
    second.max_tokens = Some(10_250);
    let pipeline = world.write_pipeline(&second);
    let (code, result, stderr) = run(&world, &pipeline, "carried-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 2, "{result}");
    assert_eq!(result["cache_hits"], 2, "{result}");
    assert_eq!(generate_calls(&fake), 2, "a paid answer is not paid again");
    // What was used is copied to the control place, and nothing is taken from beside the data.
    let carried = starting(&s3, &format!("records-two/{RECORDS}shared/cache/"));
    assert_eq!(carried.len(), 2, "{:?}", s3.keys());
    let kept = starting(&s3, &format!("stage-two/{RECORDS}shared/cache/"));
    assert_eq!(kept.len(), 2, "{:?}", s3.keys());

    world.publish_origin("origin-2", &[Memo::stored("r3")]);
    let (code, result, stderr) = run(&world, &pipeline, "carried-2");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert_eq!(result["limit"]["used"], 2 * PAID, "{result}");
    assert_eq!(generate_calls(&fake), 2, "a spent limit stays spent");
}

/// Against a disposable loopback PostgreSQL, the fixture the adapter's own tests use.
#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: CLYOTE_TEST_POSTGRES_DISPOSABLE=1, CLYOTE_TEST_POSTGRES_PORT and CLYOTE_TEST_PG_PASSWORD"]
fn a_stage_keeps_its_records_in_postgres() {
    assert_eq!(
        std::env::var("CLYOTE_TEST_POSTGRES_DISPOSABLE").as_deref(),
        Ok("1"),
        "set CLYOTE_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
    );
    let port: u16 = std::env::var("CLYOTE_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .expect("CLYOTE_TEST_POSTGRES_PORT must be an explicit port");
    let schema = format!("enrich_records_{}", std::process::id());
    let control = format!(
        "      type: postgres\n      host: 127.0.0.1\n      port: {port}\n      database: clyote_test\n      username: clyote_test\n      target_schema: {schema}\n      ssl_mode: disable\n  secrets:\n    control_secret: env:CLYOTE_TEST_PG_PASSWORD\n"
    );
    let world = World::new("control-postgres");
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (fake, _) = responder::start(Script::default());
    let s3 = FakeS3::start();
    let mut stage = settings(
        "surveys-postgres",
        &fake.endpoint,
        destination(&s3, "stage-pg", &control),
    );

    let pipeline = world.write_pipeline(&stage);
    let (code, result, stderr) = run(&world, &pipeline, "pg-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(generate_calls(&fake), 2);
    let beside = starting(&s3, &format!("stage-pg/{RECORDS}"));
    assert!(beside.is_empty(), "records beside the data: {beside:?}");
    assert_eq!(location(&s3, "stage-pg", "surveys-postgres")["version"], 2);
    // The SQL view of what the model was paid reads the records of a `control` block too.
    assert_eq!(
        paid_runs(port, &schema, "surveys-postgres"),
        [format!(
            "{} example-model",
            clyote_runtime::invocation::logical_run_id("surveys-postgres", "pg-1")
        )]
    );

    // The same memos again: both answers come from the database.
    world.publish_origin("origin-2", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (code, result, stderr) = run(&world, &pipeline, "pg-2");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["cache_hits"], 2, "{result}");
    assert_eq!(generate_calls(&fake), 2, "a paid answer is not paid again");

    // The total is what the database holds and what 0.4.0 left beside the data, together.
    spend_before(&s3, "stage-pg", "surveys-postgres", 2 * PAID);
    stage.max_tokens = Some(11_500);
    let pipeline = world.write_pipeline(&stage);
    world.publish_origin("origin-3", &[Memo::stored("r3")]);
    let (code, result, stderr) = run(&world, &pipeline, "pg-3");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert_eq!(result["limit"]["used"], 4 * PAID, "{result}");
    assert_eq!(generate_calls(&fake), 2);
}

/// The runs of the stage `id` that paid the model, each with the model it asked, as
/// `clyote_control_model_spend` of the schema gives them.
#[cfg(feature = "postgres-destination")]
fn paid_runs(port: u16, schema: &str, id: &str) -> Vec<String> {
    let mut client = postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("clyote_test")
        .password(std::env::var("CLYOTE_TEST_PG_PASSWORD").expect("CLYOTE_TEST_PG_PASSWORD"))
        .dbname("clyote_test")
        .connect(postgres::NoTls)
        .expect("connect to the disposable server");
    let sql = format!(
        "SELECT run_id || ' ' || model FROM \"{schema}\".clyote_control_model_spend \
         WHERE pipeline_id = $1 AND provider_calls > 0 ORDER BY run_id"
    );
    client
        .query(&sql, &[&id])
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .iter()
        .map(|row| row.get(0))
        .collect()
}
