use super::*;

#[test]
fn the_refusal_names_every_format_a_cursor_takes() {
    for format in CURSOR_DATETIME_FORMATS
        .iter()
        .chain(CURSOR_READ_ONLY_FORMATS)
    {
        assert!(
            [",", ".", " and"]
                .iter()
                .any(|end| CURSOR_FORMAT_REFUSED.contains(&format!(" {format}{end}"))),
            "{format}"
        );
    }
}
