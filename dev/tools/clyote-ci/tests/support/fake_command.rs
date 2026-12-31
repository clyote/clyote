//! Deterministic subprocess stand-ins, compiled only with test-fixtures.
use serde_json::{Value, json};
use std::{
    env,
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
    process, thread,
    time::Duration,
};
fn flag(name: &str) -> bool {
    env::var_os(name).is_some_and(|s| !s.is_empty() && s != "0")
}
fn tables() -> Value {
    serde_json::from_slice(&fs::read(env::var("FAKE_TABLES").unwrap()).unwrap()).unwrap()
}
fn save(v: &Value) {
    fs::write(env::var("FAKE_TABLES").unwrap(), v.to_string()).unwrap();
}
/// The one error object a failed `clyote run --json` writes to standard output.
fn error_object(code: &str) -> Value {
    json!({"code": code, "hint": "See the diagnostics registry.", "run_id": "fake-run"})
}

/// `uname`, `sudo` and `docker` for the memory gate. The container of the workload named by
/// `FAKE_HANG` does not end: this process stands for it, and `docker top` reports it. The container
/// of the workload named by `FAKE_RM_FAILS` cannot be removed. `sudo` runs its command as this user.
fn memory_gate(name: &str, args: &[String]) {
    if name == "uname" {
        println!("{}", env::var("FAKE_SYSTEM").unwrap());
        return;
    }
    if name == "sudo" {
        let status = process::Command::new(&args[1]).args(&args[2..]).status();
        process::exit(status.ok().and_then(|status| status.code()).unwrap_or(127));
    }
    let pid_file = format!("{}.pid", env::var("FAKE_CALLS").unwrap());
    match args[0].as_str() {
        "run" if args.last() == env::var("FAKE_HANG").ok().as_ref() => {
            fs::write(&pid_file, process::id().to_string()).unwrap();
            println!("running 1 test");
            thread::sleep(Duration::from_secs(120));
        }
        "top" => println!(
            "PID PPID STAT WCHAN COMMAND\n{} 1 S - workloads",
            fs::read_to_string(pid_file).unwrap()
        ),
        "inspect" if args[2] == "{{.State.OOMKilled}}" => println!("false"),
        "inspect" => println!("exit_code=0 oom_killed=false"),
        "rm" if env::var("FAKE_RM_FAILS").is_ok_and(|workload| args[2].contains(&workload)) => {
            eprintln!("Error response from daemon: could not kill container");
            process::exit(1);
        }
        _ => (),
    }
}

fn main() {
    let argv: Vec<_> = env::args().collect();
    let name = Path::new(&argv[0]).file_name().unwrap().to_str().unwrap();
    let args = &argv[1..];
    let mut calls = OpenOptions::new()
        .create(true)
        .append(true)
        .open(env::var("FAKE_CALLS").unwrap())
        .unwrap();
    writeln!(calls,"{}",json!({"name":name,"args":args,"cwd":env::current_dir().unwrap(),"port":env::var("CLYOTE_TEST_POSTGRES_PORT").ok(),"disposable":env::var("CLYOTE_TEST_POSTGRES_DISPOSABLE").ok(),"password_length":env::var("CLYOTE_TEST_POSTGRES_PASSWORD").ok().map(|value| value.len()),"mysql_port":env::var("CLYOTE_TEST_MYSQL_PORT").ok(),"mysql_disposable":env::var("CLYOTE_TEST_MYSQL_DISPOSABLE").ok(),"mysql_password_length":env::var("CLYOTE_TEST_MYSQL_PASSWORD").ok().map(|value| value.len())})).unwrap();
    drop(calls);
    if env::var("FAKE_KIND").as_deref() == Ok("features") {
        // `FAKE_FAIL` is a list of `action:features` pairs, separated by spaces: that `cargo`
        // action fails for the build whose `--features` value it names.
        if let Some(action) = args
            .first()
            .filter(|a| matches!(a.as_str(), "build" | "test" | "clippy"))
        {
            let features = args
                .windows(2)
                .find(|pair| pair[0] == "--features")
                .map_or("", |pair| pair[1].as_str());
            let wanted = format!("{action}:{features}");
            if env::var("FAKE_FAIL")
                .unwrap_or_default()
                .split(' ')
                .any(|failing| failing == wanted)
            {
                eprintln!("error: fixture failure of {wanted}");
                process::exit(101);
            }
        }
        if args.first().map(String::as_str) == Some("tree") {
            // The inverted query `cargo tree -e features,normal -i rustls`, as the real command
            // answers it for a build that links rustls: the crate first, then its feature nodes.
            // `check_post_quantum` reads the `prefer-post-quantum` node out of this text.
            if args
                .windows(2)
                .any(|pair| pair[0] == "-i" && pair[1] == "rustls")
            {
                if flag("FAKE_RUSTLS_TREE_FAILS") {
                    eprintln!(
                        "error: package ID specification `rustls` did not match any packages"
                    );
                    process::exit(101);
                }
                println!("rustls v0.23.0");
                println!("\u{251c}\u{2500}\u{2500} rustls feature \"default\"");
                if !flag("FAKE_NO_PREFER_POST_QUANTUM") {
                    println!("\u{2514}\u{2500}\u{2500} rustls feature \"prefer-post-quantum\"");
                }
                return;
            }
            let package = args.windows(2).find(|pair| pair[0] == "-p").unwrap()[1].as_str();
            let features = args
                .windows(2)
                .find(|pair| pair[0] == "--features")
                .map(|pair| pair[1].as_str());
            if flag("FAKE_CLOUD_TREE")
                || features.is_some_and(|value| {
                    env::var("FAKE_CLOUD_TREE_FEATURES").as_deref() == Ok(value)
                })
            {
                println!("clyote-gcs v0.1.0\ngoogle-cloud-auth v1.0.0");
            } else {
                println!("{package} v0.1.0");
                match (package, features) {
                    ("clyote-gcs", _) => println!("clyote-gcs-client v0.1.0"),
                    ("clyote-extract", None) if !args.iter().any(|arg| arg == "--all-features") => {
                        println!(
                            "clyote-gcs v0.1.0\nclyote-gcs-client v0.1.0\nclyote-secret-manager v0.1.0"
                        );
                        if flag("FAKE_DEFAULT_BIGQUERY") {
                            println!("clyote-bigquery v0.1.0");
                        }
                    }
                    ("clyote-extract", Some("http,events")) => {
                        println!("clyote-gcs v0.1.0\nclyote-pubsub v0.1.0")
                    }
                    ("clyote-extract", Some("http,gcs,bigquery")) => {
                        println!("clyote-gcs v0.1.0\nclyote-bigquery v0.1.0")
                    }
                    ("clyote-extract", Some("http,gcs,sheets")) => {
                        println!("clyote-gcs v0.1.0\nclyote-sheets v0.1.0")
                    }
                    ("clyote-extract", Some("s3,iceberg-rest")) => {
                        println!("clyote-s3 v0.1.0\nclyote-iceberg v0.1.0")
                    }
                    ("clyote-runtime", Some("iceberg-rest")) => println!("clyote-iceberg v0.1.0"),
                    ("clyote-transform-cli", _) => println!(
                        "clyote-transform v0.1.0\ndatafusion v1.0.0\nclyote-runtime v0.1.0\nclap v1.0.0\nparquet v1.0.0"
                    ),
                    _ => (),
                }
                if matches!(package, "clyote-transform-cli" | "clyote-runtime")
                    && features == Some("events")
                {
                    println!("clyote-pubsub v0.1.0");
                }
            }
        }
        return;
    }
    if env::var("FAKE_KIND").as_deref() == Ok("memory") {
        memory_gate(name, args);
        return;
    }
    if matches!(env::var("FAKE_KIND").as_deref(), Ok("postgres" | "mysql")) {
        match name {
            "uname" => println!(
                "{}",
                env::var("FAKE_SYSTEM").unwrap_or_else(|_| "Darwin".into())
            ),
            "nc" if !flag("FAKE_READY") => process::exit(1),
            "docker" | "podman" => {
                if args[0] == "port" {
                    println!("127.0.0.1:54321");
                }
                if args[0] == "exec" && !flag("FAKE_READY") {
                    process::exit(1);
                }
            }
            "cargo" => {
                println!("running 1 test");
                println!(
                    "test result: ok. {} passed; 0 failed; 0 ignored; 0 measured; 7 filtered out",
                    if args
                        .iter()
                        .any(|a| env::var("FAKE_ZERO_TEST").as_deref() == Ok(a.as_str()))
                    {
                        "0".to_owned()
                    } else {
                        env::var("FAKE_PASSED").unwrap()
                    }
                );
                process::exit(env::var("FAKE_CARGO_STATUS").unwrap().parse().unwrap());
            }
            _ => (),
        };
        return;
    }
    match name {
        "gcloud" => {
            if args.iter().any(|a| a == "describe") {
                println!("{}", env::var("FAKE_BUCKET_LABELS").unwrap());
            } else if args.get(1).map(String::as_str) == Some("ls") {
                println!(
                    "gs://clyote-smoke-t/pipelines/smoke-0123456789ab-gcs/commit-pointer.json\ngs://clyote-smoke-t/pipelines/someone-else/commit-pointer.json"
                );
            } else if args.get(1).map(String::as_str) == Some("rm")
                && flag("FAKE_OBJECT_DELETE_FAILURE")
            {
                process::exit(1);
            }
        }
        "bq" => {
            let op = args
                .iter()
                .find(|a| matches!(a.as_str(), "ls" | "show" | "rm" | "update" | "query"))
                .unwrap()
                .as_str();
            let mut rows = tables();
            match op {
                "ls" => {
                    if flag("FAKE_TABLE_LIST_FAILURE") {
                        process::exit(1);
                    }
                    if let Ok(output) = env::var("FAKE_TABLE_LIST_OUTPUT") {
                        println!("{output}");
                    } else {
                        let rows = rows.as_array().unwrap();
                        println!("{}", json!(&rows[..rows.len().min(1000)]));
                    }
                }
                "show" => {
                    let target = args.last().unwrap();
                    if let Some((_, table)) = target.split_once('.') {
                        if env::var("FAKE_TABLE_SHOW_FAILURE").as_deref() == Ok(table) {
                            process::exit(1);
                        }
                        let Some(row) = rows
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|r| r["tableReference"]["tableId"] == table)
                        else {
                            process::exit(1);
                        };
                        if flag("FAKE_WRONG_METADATA_IDENTITY") {
                            println!("{}", json!({"tableReference":{"tableId":"wrong"}}));
                        } else {
                            println!("{row}");
                        }
                    } else {
                        println!("{}", env::var("FAKE_DATASET_LABELS").unwrap());
                    }
                }
                "rm" => {
                    let table = args.last().unwrap().split_once('.').unwrap().1;
                    if env::var("FAKE_TABLE_DELETE_FAILURE").as_deref() == Ok(table) {
                        process::exit(1);
                    }
                    if env::var("FAKE_TABLE_DELETE_NOOP").as_deref() != Ok(table) {
                        rows.as_array_mut()
                            .unwrap()
                            .retain(|r| r["tableReference"]["tableId"] != table);
                        save(&rows);
                    }
                }
                "query" => println!("[{{\"n\":\"2\"}}]"),
                "update" => {
                    let table = args.last().unwrap().split_once('.').unwrap().1;
                    for row in rows.as_array_mut().unwrap() {
                        if row["tableReference"]["tableId"] == table
                            && let Some(labels) =
                                row.get_mut("labels").and_then(Value::as_object_mut)
                        {
                            labels.remove("clyote-pipeline");
                        }
                    }
                    save(&rows);
                }
                _ => unreachable!(),
            }
        }
        "clyote" => {
            if !flag("FAKE_SCENARIOS") {
                process::exit(1);
            }
            // `validate pipeline FILE` and `run pipeline FILE`: the Pipeline document is the
            // positional argument.
            if args[0] == "validate" {
                assert_eq!(args[1], "pipeline");
                assert!(Path::new(&args[2]).is_file(), "no pipeline at {}", args[2]);
                return;
            }
            if args[0] == "show" && args[1] == "run" {
                if flag("FAKE_OBSOLETE_STATUS_ENVELOPE") {
                    println!("{{\"status\":\"succeeded\"}}");
                } else {
                    println!("{{\"state\":\"succeeded\"}}");
                }
                return;
            }
            assert_eq!(args[0], "run");
            assert_eq!(args[1], "pipeline");
            assert!(Path::new(&args[2]).is_file(), "no pipeline at {}", args[2]);
            eprintln!("{{\"event\":\"invocation_started\",\"idempotency_key\":\"fixture\"}}");
            let key = args[args.iter().position(|a| a == "--idempotency-key").unwrap() + 1]
                .split('-')
                .next()
                .unwrap();
            match key {
                "g2a" => {
                    // <work>/pipelines/<suffix>/pipeline.yaml
                    let work = Path::new(&args[2]).ancestors().nth(3).unwrap();
                    let mut log = OpenOptions::new()
                        .append(true)
                        .open(work.join("requests.log"))
                        .unwrap();
                    writeln!(log, "/items").unwrap();
                    thread::sleep(Duration::from_millis(500));
                }
                // The answers of a failed `run --json`, as the rc.3 binary gives them: the one
                // error object on standard output, the lifecycle events and the text diagnostic
                // (`Run <id>: <code>`) on standard error. A run refused because another holds the
                // pipeline exits 75; any other failed run exits 3.
                "g2b" => {
                    eprintln!("{{\"event\":\"run_finished\",\"error_code\":\"pipeline_active\"}}");
                    if flag("FAKE_RC2_RUN_ERROR") {
                        // The rc.2 answer: the object on standard error, exit 3.
                        eprintln!("{{\"code\":\"pipeline_active\",\"run_id\":\"fake-run\"}}");
                        process::exit(3);
                    }
                    if flag("FAKE_OBSOLETE_RUN_ERROR_ENVELOPE") {
                        println!("{{\"error_code\":\"pipeline_active\"}}");
                    } else if !flag("FAKE_LIFECYCLE_ERROR_ONLY") {
                        println!("{}", error_object("pipeline_active"));
                    }
                    eprintln!("Run fake-run: pipeline_active");
                    process::exit(75);
                }
                "b2" => {
                    println!("{}", error_object("CLY-BIGQUERY-TABLE-NOT-OWNED"));
                    eprintln!("Run fake-run: CLY-BIGQUERY-TABLE-NOT-OWNED");
                    process::exit(3);
                }
                "i1" => {
                    if flag("FAKE_IAM_CREATES_STAGE") {
                        let mut rows = tables();
                        rows.as_array_mut().unwrap().push(json!({"tableReference":{"projectId":"disposable-proj-1","datasetId":"clyote_smoke_t","tableId":format!("stage_{}","e".repeat(32))},"labels":{"clyote-pipeline":"575b67c1b18fd342117b05a03acfda11"}}));
                        save(&rows);
                    }
                    println!(
                        "{}",
                        error_object("CLY-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED")
                    );
                    eprintln!("Run fake-run: CLY-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED");
                    process::exit(3);
                }
                _ => (),
            }
            println!("{{\"status\":\"succeeded\",\"run_id\":\"fake-run\",\"reused\":true}}");
        }
        _ => {
            eprintln!("unexpected fake command {name}");
            process::exit(99);
        }
    }
}
