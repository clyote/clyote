use super::*;

#[test]
fn a_raw_table_is_called_by_its_two_part_name() {
    let key = r#"[null,"earthquakes"]"#;
    assert_eq!(raw(key, [key], None).as_deref(), Some("raw.earthquakes"));
    // The destination's name is for a name SQL cannot write as it is.
    assert_eq!(
        raw(key, [key], Some("clyote_earthquakes")).as_deref(),
        Some("raw.earthquakes")
    );
    let spaced = r#"[null,"My Table"]"#;
    assert_eq!(
        raw(spaced, [spaced], Some("my_table")).as_deref(),
        Some("raw.my_table")
    );
    assert_eq!(
        raw(spaced, [spaced], None).as_deref(),
        Some("raw.\"My Table\"")
    );
    let (one, two) = (r#"["public","items"]"#, r#"["shop","items"]"#);
    assert_eq!(
        raw(one, [one, two], None).as_deref(),
        Some("raw.\"public/items\"")
    );
    assert_eq!(raw("no key", [], None), None);
}
