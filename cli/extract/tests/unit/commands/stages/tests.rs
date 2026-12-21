use super::*;
use serde_json::json;

#[test]
fn a_stage_key_derives_from_the_run_key_and_stays_a_valid_key() {
    assert_eq!(stage_key("monday", "species"), "monday:species");
    let long = "k".repeat(128);
    let derived = stage_key(&long, "species");
    assert!(
        crate::commands::valid_idempotency_key(&derived),
        "{derived}"
    );
    assert!(derived.starts_with("stage:"), "{derived}");
    // The same run key gives the same stage key, and another stage another one.
    assert_eq!(derived, stage_key(&long, "species"));
    assert_ne!(derived, stage_key(&long, "kinds"));
}

#[test]
fn only_the_enrich_stages_that_say_serve_true_are_served() {
    let document = json!({"enrich": {
        "a": {"serve": true},
        "b": {"serve": false},
        "c": {},
    }});
    assert_eq!(served(&document).into_iter().collect::<Vec<_>>(), ["a"]);
}

#[test]
fn a_stage_result_is_read_from_the_last_object_of_its_output() {
    let stdout = b"a warning\n{\"status\":\"succeeded\",\"run_id\":\"r\",\"outputs\":[{\"records\":2},{\"records\":3}]}\n";
    let answered = answer(stdout);
    assert_eq!(summary(&answered), "succeeded, 5 row(s) written.");
    let mut entry = Map::new();
    copy(&answered, &mut entry);
    assert_eq!(
        Value::Object(entry),
        json!({"status": "succeeded", "run_id": "r"})
    );
    assert_eq!(answer(b"not json"), Value::Null);
    assert_eq!(
        summary(&json!({"status": "succeeded", "idle": true})),
        "nothing new to read."
    );
    assert_eq!(
        summary(&json!({"reused": true})),
        "already done with this idempotency key."
    );
    assert_eq!(
        summary(&json!({"status": "succeeded", "provider_calls": 3, "cost_usd": 0.5})),
        "succeeded. 3 model call(s), $0.500000."
    );
}

#[test]
fn a_path_is_quoted_only_when_a_shell_would_split_it() {
    assert_eq!(
        quoted(Path::new("pipelines/pokeapi/pipeline.yaml")),
        "pipelines/pokeapi/pipeline.yaml"
    );
    assert_eq!(
        quoted(Path::new("my pipelines/it's.yaml")),
        r"'my pipelines/it'\''s.yaml'"
    );
}
