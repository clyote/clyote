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
    // A small double has as many digits as another, further from the point.
    for small in [
        1e-65,
        1e-66,
        3.2e-80,
        1.234_567_890_123_456_7e-50,
        5e-324,
        -1e-300,
    ] {
        let text = serde_json::Number::from_f64(small).unwrap();
        assert_eq!(sent(&format!("[{text}]")), shortest(small), "{text}");
    }
    assert_eq!(sent(&format!("[0.{}1]", "0".repeat(65))), shortest(1e-66));
    // Every digit of the double 0.1 is the double 0.1, and of a small one too.
    assert_eq!(sent(&format!("[{:.60}]", 0.1_f64)), shortest(0.1));
    assert_eq!(sent(&format!("[{:.1074}]", 5e-324_f64)), shortest(5e-324));
    assert_eq!(sent("[-0.0]"), shortest(-0.0));
    for rounded in [
        "[0.1234567890123456789]",
        "[1.2345678901234567891e-50]",
        "[1.2345678901234567891e-300]",
        // Less than the least double, and more than the largest.
        "[1e-400]",
        "[1e400]",
    ] {
        assert_eq!(sent(rounded), None, "{rounded}");
    }
    // No double is 10^65 + 1.
    assert_eq!(sent(&format!("[1{}1]", "0".repeat(64))), None);
}
