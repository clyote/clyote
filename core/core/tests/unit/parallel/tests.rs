use super::*;
use serde_json::json;

fn refused(document: &Value) -> Vec<(&'static str, String)> {
    let mut errors = Vec::new();
    validate(document, &mut errors);
    errors
        .into_iter()
        .map(|error| (error.code, error.path))
        .collect()
}

#[test]
fn a_pipeline_without_the_key_asks_for_nothing() {
    let document = json!({"id": "orders"});

    assert_eq!(of(&document), None);
    assert!(refused(&document).is_empty());
}

#[test]
fn a_whole_number_from_1_to_32_is_taken() {
    for number in [1, 4, 32] {
        let document = json!({"parallel": number});

        assert_eq!(of(&document), Some(number));
        assert!(refused(&document).is_empty());
    }
}

#[test]
fn any_other_value_is_refused_at_its_path() {
    for value in [
        json!(0),
        json!(33),
        json!(-1),
        json!(1.5),
        json!("4"),
        json!(null),
        json!(true),
        json!({"extract": 4}),
    ] {
        let document = json!({"parallel": value});

        assert_eq!(
            refused(&document),
            [("CLY-PARALLEL-INVALID", "/parallel".to_owned())],
            "{document}"
        );
        assert_eq!(of(&document), None, "{document}");
    }
}
