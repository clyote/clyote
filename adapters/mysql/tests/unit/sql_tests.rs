use super::*;

#[test]
fn a_json_column_takes_a_double_however_it_is_spelled_and_no_number_it_would_round() {
    let check =
        |text: &str| validate_json_numbers(&serde_json::from_str::<Value>(text).unwrap()).is_ok();
    assert!(check("[1e23, 99999999999999991611392.0, 0.5]"));
    // 1e65 as a double: 65 digits written whole, 66 as `1e65`, which the column cannot hold.
    assert!(check(&format!("[{:.1}]", 1e65_f64)));
    assert!(!check("[0.1234567890123456789]"));
}
