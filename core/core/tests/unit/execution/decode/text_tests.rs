//! The charset of a text page.

use super::to_utf8;

fn read(content_type: Option<&str>, body: &[u8]) -> Result<String, String> {
    to_utf8(content_type, body.to_vec()).map(|text| String::from_utf8(text).expect("UTF-8"))
}

#[test]
fn a_page_without_a_charset_is_utf_8() {
    assert_eq!(read(None, "café".as_bytes()).unwrap(), "café");
    assert_eq!(read(Some("text/html"), b"a").unwrap(), "a");
    assert_eq!(read(Some("text/html"), b"").unwrap(), "");
    assert_eq!(read(None, b"caf\xe9"), Err("UTF-8".to_owned()));
}

#[test]
fn the_content_type_names_the_charset() {
    for content_type in [
        "text/html; charset=iso-8859-1",
        "text/html;Charset=\"Windows-1252\"",
        "text/html; level=1; charset = latin1",
    ] {
        assert_eq!(read(Some(content_type), b"caf\xe9").unwrap(), "café");
    }
    assert_eq!(
        read(Some("text/html; charset=shift_jis"), b"\x93\xfa").unwrap(),
        "日"
    );
    assert_eq!(
        read(Some("text/html; charset=shift_jis"), b"\x93"),
        Err("Shift_JIS".to_owned())
    );
    assert_eq!(
        read(Some("text/html; charset=no-such"), b"a"),
        Err("no-such".to_owned())
    );
}

#[test]
fn a_byte_order_mark_goes_first_and_is_not_text() {
    assert_eq!(read(None, b"\xef\xbb\xbfa").unwrap(), "a");
    assert_eq!(
        read(Some("text/html; charset=iso-8859-1"), b"\xff\xfea\0").unwrap(),
        "a"
    );
}
