use super::*;

#[test]
fn a_json_column_takes_a_double_however_it_is_spelled_and_no_number_it_would_round() {
    let sent = |text: &str| {
        json_value(&serde_json::from_str::<Value>(text).unwrap())
            .ok()
            .map(|value| value.to_string())
    };
    let shortest = |double: f64| {
        Some(format!(
            "[{}]",
            serde_json::Number::from_f64(double).unwrap()
        ))
    };
    // 1e65 has 66 digits written as that, and its double has 65 written whole. The server reads
    // neither run of digits exactly, so both are sent short.
    assert_eq!(sent("[1e65]"), shortest(1e65));
    assert_eq!(sent(&format!("[1{}]", "0".repeat(65))), shortest(1e65));
    assert_eq!(sent(&format!("[{:.1}]", 1e65_f64)), shortest(1e65));
    assert_eq!(sent("[99999999999999991611392.0]"), shortest(1e23));
    assert_eq!(sent("[0.5]"), shortest(0.5));
    assert_eq!(sent("[7,\"a\",null]").as_deref(), Some("[7,\"a\",null]"));
    assert_eq!(sent("[0.1234567890123456789]"), None);
    // No double is 10^65 + 1.
    assert_eq!(sent(&format!("[1{}1]", "0".repeat(64))), None);
}
