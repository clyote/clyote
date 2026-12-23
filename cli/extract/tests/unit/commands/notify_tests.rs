use super::*;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

fn part(step: &'static str, stage: Option<&str>, outcome: Outcome) -> Part {
    Part {
        step,
        stage: stage.map(str::to_owned),
        run_id: Some("run-1".to_owned()),
        outcome,
    }
}

fn succeeded(recovered: bool) -> Outcome {
    Outcome::Succeeded { rows: 3, recovered }
}

fn failed() -> Outcome {
    Outcome::Failed(Some("CLY-RUN-STAGE-FAILED".to_owned()))
}

fn named(facts: &Facts) -> Vec<Event> {
    events(facts).into_iter().map(|(event, _)| event).collect()
}

#[test]
fn each_event_is_told_at_most_once() {
    let mut facts = Facts::default();
    assert_eq!(named(&facts), []);
    facts.parts.push(part("extract", None, succeeded(false)));
    assert_eq!(named(&facts), []);
    facts
        .parts
        .push(part("transform", Some("a"), succeeded(true)));
    assert_eq!(named(&facts), [Event::Recovery]);
    // A failure in the same command outweighs a step that came back.
    facts.parts.push(part("transform", Some("b"), failed()));
    facts.parts.push(part("transform", Some("c"), failed()));
    assert_eq!(named(&facts), [Event::Failure]);
    note_change(
        &mut facts,
        "CLY-SCHEMA-DRIFT-ADDITIVE",
        "people",
        "nickname",
    );
    note_change(
        &mut facts,
        "CLY-SCHEMA-DRIFT-ADDITIVE",
        "people",
        "nickname",
    );
    note_change(&mut facts, "CLY-PROTECT-FIELD-UNSEEN", "people", "email");
    assert_eq!(named(&facts), [Event::Failure, Event::SchemaChange]);
    assert_eq!(facts.changes.len(), 1);
}

#[test]
fn each_state_an_extraction_ends_in_is_told_as_what_it_is() {
    let told = |failed_before, state, reused, idle| {
        let mut facts = Facts::default();
        let run = ("run-1", state, None);
        record_extraction(&mut facts, failed_before, run, reused, 0, idle);
        (named(&facts), facts.cancelled)
    };
    assert_eq!(
        told(true, "succeeded", false, false),
        (vec![Event::Recovery], false)
    );
    assert_eq!(told(false, "succeeded", false, false), (vec![], false));
    // A run that found nothing new is no failure, and left no record to be a recovery.
    assert_eq!(told(false, "idle", false, true), (vec![], false));
    assert_eq!(told(true, "idle", false, true), (vec![], false));
    assert_eq!(
        told(false, "failed", false, false),
        (vec![Event::Failure], false)
    );
    assert_eq!(
        told(false, "unknown", false, false),
        (vec![Event::Failure], false)
    );
    assert_eq!(told(true, "cancelled", false, false), (vec![], true));
    assert_eq!(told(true, "reused", true, false), (vec![], false));
}

#[test]
fn a_stage_answer_says_how_the_stage_ended() {
    let mut facts = Facts::default();
    let idle = json!({"run_id": "r", "idle": true});
    record_stage(&mut facts, true, "transform", "clean", "succeeded", &idle);
    assert_eq!(
        named(&facts),
        [],
        "a run that left no record is no recovery"
    );
    let done = json!({"run_id": "r", "outputs": [{"records": 2}, {"records": 3}]});
    record_stage(&mut facts, true, "transform", "clean", "succeeded", &done);
    assert_eq!(named(&facts), [Event::Recovery]);
    record_stage(&mut facts, false, "transform", "x", "busy", &done);
    let reused = json!({"reused": true, "code": "CLY-A"});
    record_stage(&mut facts, false, "transform", "x", "failed", &reused);
    assert_eq!(facts.parts.len(), 2);
}

#[test]
fn a_notice_holds_codes_and_counts_and_no_name_of_a_field_or_message() {
    let mut facts = Facts::default();
    note_change(
        &mut facts,
        "CLY-SCHEMA-DRIFT-ADDITIVE",
        "people",
        "canary-field",
    );
    note_change(&mut facts, "CLY-SCHEMA-DRIFT-BREAKING", "people", "other");
    facts.parts.push(part(
        "extract",
        None,
        Outcome::Failed(Some("source said: canary-value".to_owned())),
    ));
    let now = Utc::now();
    for (event, about) in events(&facts) {
        let body = notice(event, "people", &facts, about, now, now);
        let text = body.to_string();
        assert!(!text.contains("canary"), "{text}");
        assert_eq!(body.as_object().unwrap().len(), 14, "{text}");
        assert_eq!(body["version"], 1);
        assert_eq!(body["counts"]["schema_changes"], 2);
        assert!(body["text"].as_str().unwrap().contains("pipeline people"));
    }
    let changed = notice(Event::SchemaChange, "people", &facts, None, now, now);
    assert_eq!(changed["code"], "CLY-SCHEMA-DRIFT-BREAKING");
    assert_eq!(test_body("people", now).as_object().unwrap().len(), 14);
}

#[derive(Clone, Copy)]
enum Answer {
    Status(u16),
    After(Duration),
    Redirect,
    Never,
}

/// A loopback receiver: how many requests reached it, and a client that trusts it.
fn receiver(answer: Answer) -> (impl HttpPort, String, Arc<Mutex<usize>>) {
    let signed = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let ca = std::env::temp_dir().join(format!("clyote-notify-ca-{}-{port}", std::process::id()));
    std::fs::write(&ca, signed.cert.pem()).unwrap();
    let client = super::super::source_client(clyote_core::TransportSettings {
        egress_allow_hosts: vec!["localhost".to_owned()],
        extra_ca_file: Some(ca.clone()),
        ..Default::default()
    })
    .unwrap();
    let _ = std::fs::remove_file(&ca);
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(signed.signing_key.serialize_der());
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![signed.cert.der().clone()], key.into())
        .unwrap(),
    );
    let requests: Arc<Mutex<usize>> = Arc::default();
    let seen = requests.clone();
    // The threads end with the test process.
    std::thread::spawn(move || {
        for socket in listener.incoming().flatten() {
            let (config, seen) = (config.clone(), seen.clone());
            std::thread::spawn(move || {
                let connection = rustls::ServerConnection::new(config).unwrap();
                let mut tls = rustls::StreamOwned::new(connection, socket);
                let mut head = Vec::new();
                let mut byte = [0];
                while !head.ends_with(b"\r\n\r\n") {
                    if tls.read_exact(&mut byte).is_err() {
                        return;
                    }
                    head.push(byte[0]);
                }
                let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
                let length = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .and_then(|length| length.trim().parse().ok())
                    .unwrap_or(0);
                let mut body = vec![0; length];
                if tls.read_exact(&mut body).is_err() {
                    return;
                }
                *seen.lock().unwrap() += 1;
                let status = match answer {
                    Answer::Status(status) => status,
                    Answer::After(wait) => {
                        std::thread::sleep(wait);
                        204
                    }
                    Answer::Redirect => 307,
                    Answer::Never => {
                        std::thread::sleep(Duration::from_secs(30));
                        return;
                    }
                };
                let _ = write!(
                    tls,
                    "HTTP/1.1 {status} X\r\nLocation: /elsewhere\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = tls.flush();
            });
        }
    });
    (client, format!("https://localhost:{port}/hook"), requests)
}

#[test]
fn a_receiver_is_tried_twice_at_most_and_never_followed() {
    for (answer, outcome, tries) in [
        (Answer::Status(200), Ok(()), 1),
        (Answer::After(Duration::from_millis(300)), Ok(()), 1),
        (Answer::Status(500), Err("server_error"), 2),
        (Answer::Status(429), Err("server_error"), 2),
        (Answer::Status(404), Err("status_refused"), 1),
        (Answer::Redirect, Err("redirect_refused"), 1),
        (Answer::Never, Err("no_answer"), 2),
    ] {
        let (mut client, address, requests) = receiver(answer);
        let timeout = Duration::from_secs(2);
        let sent = post(&mut client, &address, &json!({"text": "t"}), timeout);
        assert_eq!(sent, outcome);
        assert_eq!(*requests.lock().unwrap(), tries, "{outcome:?}");
    }
}

#[test]
fn a_run_that_was_cancelled_is_not_a_failure_that_came_before() {
    let run = |state: &'static str| clyote_core::commit::RunSummary {
        run_id: "r".to_owned(),
        attempt_id: "a".to_owned(),
        state,
        started_at: Utc::now(),
        finished_at: Utc::now(),
        rows: 0,
        error_code: None,
    };
    assert!(last_failed(&[run("cancelled"), run("failed")]));
    assert!(!last_failed(&[run("succeeded"), run("failed")]));
    assert!(!last_failed(&[]));
}
