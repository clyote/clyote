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

#[test]
fn a_time_as_e_mail_writes_it_is_read_and_written() {
    let format = "%a, %d %b %Y %H:%M:%S %z";
    assert!(cursor_format_ok(format));
    let value = Value::String("Fri, 13 Aug 2010 01:16:24 +0000".to_owned());
    let at = parse_one(format, &value).expect("a time");
    assert_eq!(at.to_rfc3339(), "2010-08-13T01:16:24+00:00");
    assert_eq!(
        write_at(format, at.fixed_offset()),
        value.as_str().map(str::to_owned)
    );
    assert_eq!(format_unit(format), Some(FormatUnit::Micros(1_000_000)));
}
