//! A stream that does not paginate and whose response says there is more: a warning of the run,
//! never a guess that changes what the run does.
use serde_json::Value;
use std::{cell::RefCell, collections::BTreeMap};

use crate::execution::response_probe::ProbeSet;

/// The objects of a response that commonly describe its paging; the empty name is the response.
const HOLDERS: [&str; 6] = ["", "links", "_links", "meta", "paging", "pagination"];
/// Keys that hold the address of the next page.
const LINKS: [&str; 5] = [
    "next",
    "next_url",
    "next_page_url",
    "nextLink",
    "@odata.nextLink",
];
/// Keys that hold the token or number of the next page.
const TOKENS: [&str; 4] = [
    "next_cursor",
    "next_page_token",
    "nextPageToken",
    "next_page",
];
/// Keys that say outright that there is another page.
const FLAGS: [&str; 4] = ["has_more", "hasMore", "has_next", "has_next_page"];
/// Keys that hold how many records there are in all.
const TOTALS: [&str; 4] = ["total", "total_count", "totalCount", "total_results"];

/// One stream that was read once and whose response said there is more.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MorePages {
    pub stream: String,
    /// What in the response said so.
    pub evidence: String,
}

impl MorePages {
    /// What a person is told. `pipeline` is how the run named its Pipeline.
    pub fn message(&self, pipeline: &str) -> String {
        format!(
            "The response of stream `{stream}` shows more pages ({evidence}) and the manifest does not paginate it, so only the first page was read. Run `{cli} detect pagination --pipeline {pipeline} --stream {stream}`.",
            stream = self.stream,
            evidence = self.evidence,
            cli = crate::product::binary::CLI,
        )
    }
}

thread_local! {
    static NOTED: RefCell<Vec<MorePages>> = const { RefCell::new(Vec::new()) };
}

/// Note a stream of the run this thread is executing, for [`take`].
pub(crate) fn note(found: MorePages) {
    NOTED.with(|noted| noted.borrow_mut().push(found));
}

/// The streams of the last run of this thread since the last take, taken.
pub fn take() -> Vec<MorePages> {
    NOTED.with(|noted| std::mem::take(&mut *noted.borrow_mut()))
}

/// The keys [`evidence`] reads, for a page that is read as it arrives.
pub(crate) fn probes() -> ProbeSet {
    let keys = LINKS.iter().chain(&TOKENS).chain(&FLAGS).chain(&TOTALS);
    ProbeSet::new(
        HOLDERS
            .iter()
            .flat_map(|holder| {
                keys.clone().map(move |key| {
                    [*holder, *key]
                        .into_iter()
                        .filter(|part| !part.is_empty())
                        .map(str::to_owned)
                        .collect()
                })
            })
            .collect(),
    )
}

/// What in a response of `items` records says that there are more, if anything does. The body is
/// looked at only when the records are in a field of it (`records_in_a_field`): in a response that
/// is itself the record, `total` or `next` may be any field of that record.
pub(crate) fn evidence(
    headers: &BTreeMap<String, String>,
    body: &Value,
    items: usize,
    records_in_a_field: bool,
) -> Option<String> {
    // An empty page is the end, whatever else the response carries.
    if items == 0 {
        return None;
    }
    let next_relation = |link: &String| {
        link.split(';')
            .skip(1)
            .any(|part| part.trim().starts_with("rel=\"next\"") || part.trim() == "rel=next")
    };
    if headers
        .iter()
        .any(|(name, link)| name.eq_ignore_ascii_case("link") && next_relation(link))
    {
        return Some("a `Link` header with rel=next".to_owned());
    }
    if !records_in_a_field {
        return None;
    }
    HOLDERS.iter().find_map(|holder| {
        let object = if holder.is_empty() {
            body
        } else {
            body.get(holder)?
        };
        let named = |key: &str| {
            if holder.is_empty() {
                key.to_owned()
            } else {
                format!("{holder}.{key}")
            }
        };
        let link = LINKS.iter().find(|key| match object.get(**key) {
            Some(Value::String(url)) => ["http://", "https://", "/", "?"]
                .iter()
                .any(|start| url.starts_with(start)),
            Some(Value::Object(link)) => link.get("href").is_some_and(Value::is_string),
            _ => false,
        });
        let token = || {
            TOKENS.iter().find(|key| match object.get(**key) {
                Some(Value::String(token)) => !token.is_empty(),
                Some(Value::Number(number)) => number.as_u64().is_some_and(|n| n > 0),
                _ => false,
            })
        };
        let flag = || {
            FLAGS
                .iter()
                .find(|key| object.get(**key) == Some(&Value::Bool(true)))
        };
        if let Some(key) = link.or_else(token).or_else(flag) {
            return Some(format!("`{}` in the response", named(key)));
        }
        TOTALS.iter().find_map(|key| {
            let total = object.get(*key)?.as_u64()?;
            (total > items as u64)
                .then(|| format!("`{}` is {total} and {items} were read", named(key)))
        })
    })
}

#[cfg(test)]
#[path = "../tests/unit/more_pages/tests.rs"]
mod tests;
