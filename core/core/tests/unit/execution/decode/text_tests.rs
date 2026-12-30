//! The charset of a text page.

use super::to_utf8;

fn read(content_type: Option<&str>, body: &[u8]) -> Result<String, Option<&'static str>> {
    to_utf8(content_type, body.to_vec()).map(|text| String::from_utf8(text).expect("UTF-8"))
}

#[test]
fn a_page_without_a_charset_is_utf_8() {
    assert_eq!(read(None, "café".as_bytes()).unwrap(), "café");
    assert_eq!(read(Some("text/html"), b"a").unwrap(), "a");
    assert_eq!(read(Some("text/html"), b"").unwrap(), "");
    assert_eq!(read(None, b"caf\xe9"), Err(Some("UTF-8")));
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
        Err(Some("Shift_JIS"))
    );
    // Nothing of a name that is not known comes back.
    assert_eq!(read(Some("text/html; charset=no-such"), b"a"), Err(None));
}

/// A `;` inside a quoted value starts no parameter, and a quote elsewhere in a value hides none.
#[test]
fn a_quoted_parameter_names_no_charset() {
    for content_type in [
        r#"text/html; profile="x;charset=latin1"; charset=utf-8"#,
        r#"text/html; profile = "x\";charset=latin1"; charset=utf-8"#,
        r#"text/html; charset="utf-8"; profile=";charset=latin1""#,
    ] {
        assert_eq!(read(Some(content_type), "é".as_bytes()).unwrap(), "é");
    }
    assert_eq!(
        read(Some(r#"text/html; title=5"; charset=latin1"#), b"\xe9").unwrap(),
        "é"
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

#[test]
fn a_meta_tag_names_the_charset_when_the_content_type_does_not() {
    for page in [
        &b"<meta charset=iso-8859-1>caf\xe9"[..],
        b"<!doctype html><html><head>\n<META CharSet = \"windows-1252\"/>caf\xe9",
        b"<meta http-equiv=Content-Type content='text/html; charset=latin1'>caf\xe9",
        b"<meta http-equiv=Content-Type content='text/html; profile=charset; charset=windows-1252'>caf\xe9",
        b"<meta content=\"text/html;charset=latin1\" http-equiv=\"content-type\">caf\xe9",
        b"<meta http-equiv=content-type content='text/html; charset=\" windows-1252 \"'>caf\xe9",
        b"<meta http-equiv=content-type content=\"text/html; charset=' latin1'; x=y\">caf\xe9",
        b"<a title=\"<meta charset=utf-8>\"><!-- <meta charset=utf-8> --><meta charset=latin1>caf\xe9",
        b"<meta charset=no-such><meta charset=latin1>caf\xe9",
    ] {
        for content_type in [None, Some("text/html")] {
            let text = read(content_type, page).unwrap();
            assert!(text.ends_with("café"), "{text}");
        }
    }
    // A tag that could be read byte by byte is in no UTF-16 page.
    assert!(
        read(None, b"<meta charset=utf-16>a")
            .unwrap()
            .ends_with('a')
    );
}

#[test]
fn the_content_type_goes_before_the_meta_tag() {
    let page = "<meta charset=latin1>café";
    assert_eq!(
        read(Some("text/html; charset=utf-8"), page.as_bytes()).unwrap(),
        page
    );
}

#[test]
fn a_meta_tag_that_is_not_one_of_a_page_names_nothing() {
    let late = [&[b' '; 1024][..], b"<meta charset=latin1>caf\xe9"].concat();
    for (content_type, page) in [
        (None, &late[..]),
        (Some("text/plain"), b"<meta charset=latin1>caf\xe9"),
        (None, b"<!-- <meta charset=latin1> caf\xe9"),
        (None, b"<p data-x='<meta charset=latin1>'>caf\xe9"),
        (None, b"<meta content='text/html; charset=latin1'>caf\xe9"),
        (None, b"<metadata charset=latin1>caf\xe9"),
        (
            None,
            b"<meta http-equiv=content-type content='charset=\"latin1'>caf\xe9",
        ),
    ] {
        assert_eq!(read(content_type, page), Err(Some("UTF-8")), "{page:?}");
    }
}

/// Markup that stops in the middle of anything is read to its end and never past it.
#[test]
fn a_broken_start_of_a_page_fails_nothing() {
    for page in [
        "<",
        "<!",
        "<!-",
        "<!--",
        "<!-->",
        "</",
        "</a",
        "<?",
        "<meta",
        "<meta ",
        "<meta /",
        "<meta charset",
        "<meta charset=",
        "<meta charset=\"",
        "<meta =",
        "<a b=c",
        "<a b='",
        "<meta http-equiv=content-type content='charset='>",
    ] {
        assert_eq!(read(None, page.as_bytes()).unwrap(), page);
        for filler in [1023 - page.len(), 1024 - page.len(), 1025 - page.len()] {
            let long = format!("{}{page}", " ".repeat(filler));
            assert_eq!(read(None, long.as_bytes()).unwrap(), long);
        }
    }
}
