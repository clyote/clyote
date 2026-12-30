//! The body of a `decoder: text` stream: a whole page as one record, in the charset the response
//! names, or the page itself.

use encoding_rs::{Encoding, UTF_8, UTF_16BE, UTF_16LE, WINDOWS_1252, X_USER_DEFINED};

#[cfg(test)]
#[path = "../../../tests/unit/execution/decode/text_tests.rs"]
mod tests;

/// How far into a page a `<meta>` tag is looked for, as a browser does.
const PRESCAN_BYTES: usize = 1024;

/// The charset that a `Content-Type` value names. A `;` inside a quoted value of another
/// parameter is part of that value: a quote opens one only right after its `=`.
fn label(content_type: &str) -> Option<&str> {
    let (mut quoted, mut escaped, mut after_equals) = (false, false, false);
    let parameters = content_type.split(move |c: char| {
        if quoted {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
            return false;
        }
        quoted = after_equals && c == '"';
        after_equals = c == '=' || (after_equals && c.is_ascii_whitespace());
        c == ';'
    });
    parameters.skip(1).find_map(|parameter| {
        let (name, value) = parameter.split_once('=')?;
        let value = value.trim().trim_matches(['"', '\'']);
        (name.trim().eq_ignore_ascii_case("charset") && !value.is_empty()).then_some(value)
    })
}

/// Whether a browser would read the body as an HTML page, and so look into it for its charset.
fn is_html(content_type: Option<&str>) -> bool {
    content_type.is_none_or(|value| {
        let media = value.split(';').next().unwrap_or_default().trim();
        ["", "text/html", "application/xhtml+xml"]
            .iter()
            .any(|html| media.eq_ignore_ascii_case(html))
    })
}

/// The charset that a `<meta>` tag in the first [`PRESCAN_BYTES`] of a page names, read as a
/// browser reads it before it knows the charset: `<meta charset=...>`, or `http-equiv` with
/// `content`. Comments and the attributes of other tags are passed over, and a name that is not
/// known is as if it were not there. The page is hostile input: every step moves forward.
fn declared(body: &[u8]) -> Option<&'static Encoding> {
    let head = &body[..body.len().min(PRESCAN_BYTES)];
    let mut at = 0;
    while at < head.len() {
        let rest = &head[at..];
        if rest.starts_with(b"<!--") {
            // The dashes that open a comment may close it too: `<!-->`.
            at += 2 + rest[2..].windows(3).position(|end| end == b"-->")? + 3;
            continue;
        }
        if rest.len() > 5
            && rest[..5].eq_ignore_ascii_case(b"<meta")
            && (rest[5].is_ascii_whitespace() || rest[5] == b'/')
        {
            at += 5;
            if let Some(encoding) = meta_charset(head, &mut at) {
                return Some(encoding);
            }
        } else if let [b'<', b'/', first, ..] | [b'<', first, ..] = rest
            && first.is_ascii_alphabetic()
        {
            while at < head.len() && !head[at].is_ascii_whitespace() && head[at] != b'>' {
                at += 1;
            }
            while attribute(head, &mut at).is_some() {}
        } else if let [b'<', b'!' | b'/' | b'?', ..] = rest {
            at += rest.iter().position(|byte| *byte == b'>')?;
        }
        at += 1;
    }
    None
}

/// The charset of the `<meta>` tag whose attributes start at `at`.
fn meta_charset(head: &[u8], at: &mut usize) -> Option<&'static Encoding> {
    let (mut charset, mut content, mut pragma) = (None, None, false);
    while let Some((name, value)) = attribute(head, at) {
        if name.eq_ignore_ascii_case(b"charset") {
            charset = charset.or(Some(value));
        } else if name.eq_ignore_ascii_case(b"content") {
            content = content.or_else(|| charset_of_content(value));
        } else if name.eq_ignore_ascii_case(b"http-equiv") {
            pragma |= value.eq_ignore_ascii_case(b"content-type");
        }
    }
    let named = charset.or(content.filter(|_| pragma))?;
    let encoding = Encoding::for_label(named)?;
    // A page whose tag could be read byte by byte is not UTF-16, whatever the tag says.
    Some(if encoding == UTF_16BE || encoding == UTF_16LE {
        UTF_8
    } else if encoding == X_USER_DEFINED {
        WINDOWS_1252
    } else {
        encoding
    })
}

/// The name and value of the attribute at `at`, which moves past it, or `None` at the end of the
/// tag. A value that the end of `head` cuts is none.
fn attribute<'a>(head: &'a [u8], at: &mut usize) -> Option<(&'a [u8], &'a [u8])> {
    let skip = |at: &mut usize, wanted: fn(u8) -> bool| {
        while head.get(*at).is_some_and(|byte| wanted(*byte)) {
            *at += 1;
        }
    };
    skip(at, |byte| byte.is_ascii_whitespace() || byte == b'/');
    if head.get(*at).is_none_or(|byte| *byte == b'>') {
        return None;
    }
    let start = *at;
    // The first byte is part of the name, also when it is `=`.
    *at += 1;
    skip(at, |byte| {
        !byte.is_ascii_whitespace() && !matches!(byte, b'=' | b'/' | b'>')
    });
    let name = &head[start..*at];
    skip(at, |byte| byte.is_ascii_whitespace());
    if head.get(*at) != Some(&b'=') {
        return Some((name, b""));
    }
    *at += 1;
    skip(at, |byte| byte.is_ascii_whitespace());
    let quote = head
        .get(*at)
        .copied()
        .filter(|byte| matches!(byte, b'"' | b'\''));
    let start = *at + usize::from(quote.is_some());
    let length = head.get(start..)?.iter().position(|byte| match quote {
        Some(quote) => *byte == quote,
        None => byte.is_ascii_whitespace() || *byte == b'>',
    });
    let Some(length) = length else {
        *at = head.len();
        return None;
    };
    *at = start + length + usize::from(quote.is_some());
    Some((name, &head[start..start + length]))
}

/// The charset inside the `content` of `http-equiv="content-type"`.
fn charset_of_content(mut content: &[u8]) -> Option<&[u8]> {
    let value = loop {
        let at = content
            .windows(7)
            .position(|word| word.eq_ignore_ascii_case(b"charset"))?;
        content = content[at + 7..].trim_ascii_start();
        // The word can stand in another value, with nothing assigned to it.
        if let Some(value) = content.strip_prefix(b"=") {
            break value.trim_ascii_start();
        }
    };
    // A quoted name is everything up to the same quote, spaces included, which the lookup of the
    // name passes over. A quote that is never closed names nothing, as a browser reads it.
    if let [quote @ (b'"' | b'\''), quoted @ ..] = value {
        let end = quoted.iter().position(|byte| byte == quote)?;
        return Some(&quoted[..end]);
    }
    let end = value
        .iter()
        .position(|byte| byte.is_ascii_whitespace() || matches!(byte, b';' | b'"' | b'\''))
        .unwrap_or(value.len());
    Some(&value[..end])
}

/// `body` as UTF-8 text. A byte order mark says the charset first, then `content_type`, then, for
/// an HTML page, its `<meta>` tag, and without any of them it is UTF-8. `Err` holds the charset
/// the bytes are not text of, or `None` when `content_type` names one that is not known: what it
/// names there is header text of the answer, which may echo a secret, so no message repeats it.
pub(in crate::execution) fn to_utf8(
    content_type: Option<&str>,
    mut body: Vec<u8>,
) -> Result<Vec<u8>, Option<&'static str>> {
    let (encoding, mark) = match Encoding::for_bom(&body) {
        Some(found) => found,
        None => match content_type.and_then(label) {
            Some(named) => match Encoding::for_label(named.as_bytes()) {
                Some(encoding) => (encoding, 0),
                None => return Err(None),
            },
            None => {
                let named = is_html(content_type).then(|| declared(&body)).flatten();
                (named.unwrap_or(UTF_8), 0)
            }
        },
    };
    body.drain(..mark);
    // Most pages are UTF-8 already and are kept as they are.
    if encoding == UTF_8 {
        return match std::str::from_utf8(&body) {
            Ok(_) => Ok(body),
            Err(_) => Err(Some(encoding.name())),
        };
    }
    encoding
        .decode_without_bom_handling_and_without_replacement(&body)
        .map(|text| text.into_owned().into_bytes())
        .ok_or(Some(encoding.name()))
}
