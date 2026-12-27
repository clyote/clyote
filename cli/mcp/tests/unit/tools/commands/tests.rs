use serde_json::json;

use super::*;

#[test]
fn a_refusal_of_create_pipeline_names_arguments_and_not_options() {
    let mut reply = Reply {
        body: json!({"diagnostics": [{
            "code": "CLY-VALUE-REQUIRED",
            "path": "/extract/destination/config/path",
            "message": "path is required by the manifest local: give --destination-value path=VALUE.",
        }]}),
        is_error: true,
    };
    name_the_arguments(&mut reply);
    assert_eq!(
        reply.body["diagnostics"][0]["message"],
        "path is required by the manifest local: give destination_value: [\"path=VALUE\"]."
    );
    assert_eq!(
        reply.body["diagnostics"][0]["hint"],
        "Give it in the argument the message names and call create_pipeline again."
    );
}

#[test]
fn a_result_without_diagnostics_gains_no_key() {
    let mut reply = Reply {
        body: json!({"exit_code": 0}),
        is_error: false,
    };
    name_the_arguments(&mut reply);
    assert_eq!(reply.body, json!({"exit_code": 0}));
}

#[test]
fn each_option_is_the_argument_of_its_name_and_other_text_stays() {
    for (said, expected) in [
        (
            "Give --source-secret api_key=REFERENCE, one of a or b.",
            "Give source_secret: [\"api_key=REFERENCE\"], one of a or b.",
        ),
        (
            "Name each one with --stream NAME.",
            "Name each one with stream: [\"NAME\"].",
        ),
        (
            "Pass --force to replace it, or --write-mode append.",
            "Pass force to replace it, or write_mode append.",
        ),
        (
            "A line -- of text with --dotenv stays.",
            "A line -- of text with --dotenv stays.",
        ),
    ] {
        assert_eq!(in_arguments(said), expected);
    }
}
