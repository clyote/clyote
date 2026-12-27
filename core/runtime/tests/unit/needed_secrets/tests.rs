use serde_json::json;

use super::*;

fn places(needed: &[NamedSecret]) -> Vec<(&str, &str)> {
    needed
        .iter()
        .map(|secret| (secret.place.as_str(), secret.reference.as_str()))
        .collect()
}

#[test]
fn every_secret_of_a_destination_a_stage_and_notify_is_found_with_its_place() {
    let document = json!({
        "extract": {"destination": {
            "secrets": {"password_secret": "env:MADE_UP_A"},
            "config": {"table": {"catalog": {"credentials_ref": "env:MADE_UP_B"}}},
        }},
        "enrich": {"kinds": {
            "model": {"api_key_secret": "env:MADE_UP_C"},
            "destination": {"secrets": {"secret": {"from": "env:MADE_UP_D", "expires_on": "2030-01-01"}}},
        }},
    });
    assert_eq!(
        places(&of_destination(&document)),
        [
            (
                "`secrets.password_secret` of the destination",
                "env:MADE_UP_A"
            ),
            (
                "`catalog.credentials_ref` of the destination",
                "env:MADE_UP_B"
            ),
        ]
    );
    assert_eq!(
        places(&of_model(&document, "kinds")),
        [("`enrich.kinds.model.api_key_secret`", "env:MADE_UP_C")]
    );
    assert_eq!(
        places(&of_stage_destination(&document, Tool::Enrich, "kinds")),
        [(
            "`secrets.secret` of the destination of stage kinds",
            "env:MADE_UP_D"
        )]
    );
    assert!(of_model(&document, "other").is_empty());
}

#[test]
fn one_message_names_every_reference_with_no_value_and_no_other() {
    // `PATH` is set in every test process; a reference of a store is not looked at.
    let needed = [
        named("`secrets.a` of the source", "env:MADE_UP_UNSET_ONE"),
        named("`secrets.b` of the source", "env:PATH"),
        named(
            "`secrets.c` of the destination",
            "projects/p/secrets/made-up",
        ),
        named("`secrets.d` of the destination", "env:MADE_UP_UNSET_TWO"),
    ];
    let failure = missing(&needed, "CLY-EXECUTION-SECRET").expect("two are unset");
    assert_eq!(failure.0.len(), 1);
    let said = failure.0[0].message;
    for part in [
        "`secrets.a` of the source reads env:MADE_UP_UNSET_ONE",
        "`secrets.d` of the destination reads env:MADE_UP_UNSET_TWO",
    ] {
        assert!(said.contains(part), "{said}");
    }
    assert!(
        !said.contains("PATH") && !said.contains("made-up"),
        "{said}"
    );
    assert!(missing(&needed[1..3], "CLY-EXECUTION-SECRET").is_none());
}

#[test]
fn a_command_that_reads_and_a_run_say_one_missing_key_the_same_way() {
    let needed = [named(
        "`secrets.api_key` of the source",
        "env:MADE_UP_UNSET_KEY",
    )];
    let said = |code| {
        let failure = missing(&needed, code).expect("the key is unset");
        (failure.0[0].code, failure.0[0].message)
    };
    let (read_code, read) = said("CLY-EXECUTION-SECRET");
    let (run_code, run) = said("CLY-SECRET-BACKEND-UNAVAILABLE");
    assert_eq!(
        (read_code, run_code),
        ("CLY-EXECUTION-SECRET", "CLY-SECRET-BACKEND-UNAVAILABLE")
    );
    assert_eq!(read, run);
    assert!(
        read.starts_with(
            "`secrets.api_key` of the source reads env:MADE_UP_UNSET_KEY, and that environment variable is not set or is empty."
        ),
        "{read}"
    );
}
