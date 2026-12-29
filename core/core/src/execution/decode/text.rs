//! The body of a `decoder: text` stream: a whole page as one record, in the charset the response
//! names.

use encoding_rs::{Encoding, UTF_8};

#[cfg(test)]
#[path = "../../../tests/unit/execution/decode/text_tests.rs"]
mod tests;

/// The longest charset name a refusal repeats.
const MAX_LABEL: usize = 32;

/// The charset that a `Content-Type` value names.
fn label(content_type: &str) -> Option<&str> {
    content_type.split(';').skip(1).find_map(|parameter| {
        let (name, value) = parameter.split_once('=')?;
        let value = value.trim().trim_matches(['"', '\'']);
        (name.trim().eq_ignore_ascii_case("charset") && !value.is_empty()).then_some(value)
    })
}

/// `body` as UTF-8 text. A byte order mark says the charset first, then `content_type`, and
/// without either it is UTF-8. `Err` holds the name of the charset the bytes are not text of, or
/// that is not known.
pub(in crate::execution) fn to_utf8(
    content_type: Option<&str>,
    mut body: Vec<u8>,
) -> Result<Vec<u8>, String> {
    let (encoding, mark) = match Encoding::for_bom(&body) {
        Some(found) => found,
        None => match content_type.and_then(label) {
            Some(named) => match Encoding::for_label(named.as_bytes()) {
                Some(encoding) => (encoding, 0),
                None => {
                    return Err(named
                        .chars()
                        .filter(char::is_ascii_graphic)
                        .take(MAX_LABEL)
                        .collect());
                }
            },
            None => (UTF_8, 0),
        },
    };
    body.drain(..mark);
    // Most pages are UTF-8 already and are kept as they are.
    if encoding == UTF_8 {
        return match std::str::from_utf8(&body) {
            Ok(_) => Ok(body),
            Err(_) => Err(encoding.name().to_owned()),
        };
    }
    encoding
        .decode_without_bom_handling_and_without_replacement(&body)
        .map(|text| text.into_owned().into_bytes())
        .ok_or_else(|| encoding.name().to_owned())
}
