//! Reading the XML the Blob service returns (listings and error bodies), and writing a block list.
//! The reader looks up the few elements Clyote needs; it is not a general XML parser.

use clyote_object_store::xml::decode;

/// The text of the first `<tag>` element in `xml`, with entities decoded.
pub(crate) fn text_of(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let length = xml[start..].find(&close)?;
    Some(decode(&xml[start..start + length]))
}

/// The inner XML of each `<tag>` element in `xml`, in order. Elements of the same name must not nest.
pub(crate) fn elements<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut found = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let body = start + open.len();
        let Some(length) = rest[body..].find(&close) else {
            break;
        };
        found.push(&rest[body..body + length]);
        rest = &rest[body + length + close.len()..];
    }
    found
}

/// The body of a Put Block List request: the block IDs in order, all committed as the latest.
pub(crate) fn block_list(ids: &[String]) -> String {
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
    for id in ids {
        out.push_str("<Latest>");
        out.push_str(id);
        out.push_str("</Latest>");
    }
    out.push_str("</BlockList>");
    out
}

#[cfg(test)]
#[path = "../tests/unit/xml.rs"]
mod tests;
