use super::*;
use serde_json::json;

#[test]
fn a_key_is_said_to_be_of_the_side_that_names_it() {
    let owners = Owners::of(&json!({
        "source": {"manifest": "official:stripe@1.2.0"},
        "destination": {"manifest": "postgres"},
    }));
    assert_eq!(owners.of_place("`secrets.api_key` of the source"), "stripe");
    assert_eq!(
        owners.of_place("`secrets.password` of the destination"),
        "postgres"
    );
    assert_eq!(
        owners.of_place("`secrets.password` of the destination of stage one"),
        "postgres"
    );
    assert_eq!(owners.of_place("`output.protect_key`"), "The pipeline");
    let nested = Owners::of(&json!({"extract": {"source": {"manifest": "shop"}}}));
    assert_eq!(nested.of_place("`secrets.token` of the source"), "shop");
    assert_eq!(
        nested.of_place("`secrets.token` of the destination"),
        "The destination"
    );
}
