//! `notify` through the binary: a Pipeline that writes to a local directory tells a loopback
//! receiver that a run failed and that the next one succeeded, without changing what the run
//! does, and neither a row nor the address is in a notice or in what the command printed.
//!
//! The API and the receiver are invented.
#![cfg(all(feature = "localfs", feature = "http"))]

use std::sync::atomic::Ordering;

use serde_json::Value;

#[path = "support/notify_harness.rs"]
mod notify_harness;
use notify_harness::{
    ADDRESS_CANARY, ADDRESS_VARIABLE, NOTHING, REFUSED, ROWS, Workspace, events, printed,
};

/// The Pipeline over a local directory.
fn local(name: &str) -> Workspace {
    Workspace::new(name, |directory| {
        format!(
            "destination:
  manifest: local
  config:
    path: {}
    format: jsonl
output:
  write_mode: append
",
            directory.join("store").display()
        )
    })
}

#[test]
fn a_failure_is_told_once_and_so_is_the_first_success_after_it() {
    let workspace = local("recovery");

    let first = workspace.run("run-1");
    assert_eq!(first.status.code(), Some(0), "{}", printed(&first));
    assert_eq!(events(&workspace.receiver.take()), [""; 0]);

    workspace.mode.store(REFUSED, Ordering::SeqCst);
    let failed = workspace.run("run-2");
    assert_eq!(failed.status.code(), Some(3), "{}", printed(&failed));
    let notices = workspace.receiver.take();
    assert_eq!(events(&notices), ["failure"], "{}", printed(&failed));
    let notice = &notices[0];
    let mut keys: Vec<&String> = notice.as_object().unwrap().keys().collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "action",
            "code",
            "counts",
            "event",
            "finished_at",
            "outcome",
            "pipeline",
            "run_id",
            "stage",
            "started_at",
            "step",
            "test",
            "text",
            "version",
        ]
    );
    assert_eq!(notice["pipeline"], "people");
    assert_eq!(notice["step"], "extract");
    assert_eq!(notice["outcome"], "failed");
    assert_eq!(notice["test"], false);
    assert!(notice["run_id"].is_string() && notice["code"].is_string());

    // The source has nothing new: the run that would otherwise leave no record still says that
    // the Pipeline is back, and the one after it says nothing.
    workspace.mode.store(NOTHING, Ordering::SeqCst);
    let back = workspace.run("run-3");
    assert_eq!(back.status.code(), Some(0), "{}", printed(&back));
    assert_eq!(
        events(&workspace.receiver.take()),
        ["recovery"],
        "{}",
        printed(&back)
    );
    let quiet = workspace.run("run-4");
    assert_eq!(quiet.status.code(), Some(0), "{}", printed(&quiet));
    assert_eq!(events(&workspace.receiver.take()), [""; 0]);
}

#[test]
fn a_notice_that_is_not_delivered_is_one_log_line_and_changes_nothing() {
    let workspace = local("refused");
    workspace.mode.store(REFUSED, Ordering::SeqCst);
    workspace.receiver.status.store(500, Ordering::SeqCst);

    let failed = workspace.run("run-1");

    assert_eq!(failed.status.code(), Some(3), "{}", printed(&failed));
    assert_eq!(workspace.receiver.take().len(), 2, "two tries");
    let log = printed(&failed);
    let lines: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("CLY-NOTIFY-NOT-DELIVERED"))
        .collect();
    assert_eq!(lines.len(), 1, "{log}");
    assert!(lines[0].contains("server_error"), "{log}");

    let plain = workspace.clyote(
        &["run", "--json", "--idempotency-key", "run-2"],
        &format!("http://localhost/{ADDRESS_CANARY}"),
        false,
    );
    assert_eq!(plain.status.code(), Some(3), "{}", printed(&plain));
    assert!(
        printed(&plain).contains("url_not_https"),
        "{}",
        printed(&plain)
    );
    assert!(workspace.receiver.take().is_empty());
}

#[test]
fn check_sends_only_when_asked_and_under_the_network_rules() {
    let workspace = local("check");
    let address = workspace.receiver.address();

    let checked = workspace.clyote(&["check", "--only", "source"], &address, false);
    assert_eq!(checked.status.code(), Some(0), "{}", printed(&checked));
    assert!(workspace.receiver.take().is_empty(), "check sends nothing");

    let asked = workspace.clyote(
        &["check", "--only", "source", "--notify", "--json"],
        &address,
        false,
    );
    assert_eq!(asked.status.code(), Some(0), "{}", printed(&asked));
    let report: Value = serde_json::from_slice(&asked.stdout).expect("a JSON report");
    assert_eq!(report["notify"]["status"], "accepted");
    let notices = workspace.receiver.take();
    assert_eq!(events(&notices), ["test"]);
    assert_eq!(notices[0]["test"], true);

    // A loopback name that `network.allow_hosts` does not list is not posted to.
    let strict = workspace.clyote(&["check", "--only", "source", "--notify"], &address, true);
    assert_eq!(strict.status.code(), Some(2), "{}", printed(&strict));
    assert!(
        printed(&strict).contains("address_refused"),
        "{}",
        printed(&strict)
    );
    assert!(workspace.receiver.take().is_empty());

    let described = workspace.clyote(&["validate"], &address, false);
    let line = format!("Notify env:{ADDRESS_VARIABLE} on: failure, recovery, schema_change");
    assert!(
        printed(&described).contains(&line),
        "{}",
        printed(&described)
    );
    let planned = workspace.clyote(&["run", "--plan", "--json"], &address, false);
    let plan: Value = serde_json::from_slice(&planned.stdout).expect("a JSON plan");
    assert_eq!(plan["notify"][0]["url"], format!("env:{ADDRESS_VARIABLE}"));
}
