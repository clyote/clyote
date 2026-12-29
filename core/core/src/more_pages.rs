//! The signs a response gives that there are more records than it holds, and the warning of a run
//! whose stream does not paginate and got such a response: never a guess that changes what the run
//! does. `detect pagination` reads the same signs.
use serde_json::{Map, Value};
use std::{cell::RefCell, collections::BTreeMap};

/// How far below the response signs are looked for: objects this many keys deep are read.
pub(crate) const SIGN_DEPTH: usize = 3;
/// The most keys one response is searched for.
const MAX_KEYS: usize = 5_000;

// The names below are compared without case, `_`, `-` and the `@odata.` prefix.
/// Keys that hold the address of the next page, or an object that does.
const LINKS: [&str; 10] = [
    "next",
    "nexturl",
    "nexturi",
    "nextpage",
    "nextpageurl",
    "nextpageuri",
    "nextlink",
    "nextpagelink",
    "nexthref",
    "nextrecordsurl",
];
/// Keys that hold the token or number of the next page wherever they are.
const TOKENS: [&str; 8] = [
    "nextcursor",
    "nextpagetoken",
    "nexttoken",
    "nextpage",
    "endcursor",
    "continuationtoken",
    "nextcontinuationtoken",
    "nextmarker",
];
/// Objects whose `next` is a token or a page number.
const PAGING_OBJECTS: [&str; 6] = ["cursor", "cursors", "paging", "pagination", "info", "meta"];
/// Objects that are about paging, so that a total or a page count in one is of the list.
const PAGING_HOLDERS: [&str; 19] = [
    "info",
    "meta",
    "metadata",
    "links",
    "paging",
    "pagination",
    "paginationinfo",
    "page",
    "pageinfo",
    "pagemeta",
    "pagemetadata",
    "cursor",
    "cursors",
    "responsemetadata",
    "resultinfo",
    "resultset",
    "searchmetadata",
    "listmetadata",
    "queryinfo",
];
/// Keys that say outright that there is another page.
const FLAGS: [&str; 8] = [
    "hasmore",
    "hasnext",
    "hasnextpage",
    "moreresults",
    "moreresultsavailable",
    "hasmoreresults",
    "hasmoreitems",
    "morerecords",
];
/// Keys that say there is another page when they are `false`.
const LAST_FLAGS: [&str; 3] = ["islastpage", "islast", "lastpage"];
/// Keys that hold how many records there are in all.
const TOTALS: [&str; 11] = [
    "total",
    "count",
    "totalcount",
    "totalresults",
    "totalrecords",
    "totalitems",
    "totalelements",
    "totalentries",
    "totalhits",
    "totalsize",
    "nbhits",
];
/// Keys that hold how many pages there are in all.
const PAGE_COUNTS: [&str; 7] = [
    "totalpages",
    "totalpage",
    "pagecount",
    "pages",
    "lastpage",
    "numpages",
    "nbpages",
];
/// Keys under which an answer repeats the paging parameters it was asked with.
const ECHOES: [&str; 15] = [
    "offset",
    "skip",
    "start",
    "startat",
    "startindex",
    "limit",
    "maxresults",
    "perpage",
    "pagesize",
    "size",
    "take",
    "top",
    "page",
    "currentpage",
    "pagenumber",
];

/// The keys from the response to a value; an array index is written as digits.
pub type KeyPath = Vec<String>;

/// A number or a value of the response, and where it is.
#[derive(Clone, Debug, PartialEq)]
pub struct Found<T> {
    pub path: KeyPath,
    pub value: T,
}

impl<T> Found<T> {
    /// The path as a person reads it, such as `info.next`.
    pub fn named(&self) -> String {
        self.path.join(".")
    }

    /// The last key of the path.
    pub fn key(&self) -> &str {
        self.path.last().map_or("", String::as_str)
    }
}

/// What the envelope of one response says about pages, the shallowest first of each kind. Only
/// signs that say something are kept: an empty, null or false one is no sign.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Signs {
    /// The address of the next page, absolute or relative.
    pub next_url: Option<Found<String>>,
    /// The token or number of the next page.
    pub token: Option<Found<Value>>,
    /// A `cursor` or `after` value that may be the token of the next page, or of this one: a lead
    /// to try, never evidence.
    pub lead: Option<Found<String>>,
    /// A flag that says there is another page, with the value it has while there is one.
    pub more: Option<Found<bool>>,
    /// A flag says there is no other page.
    pub done: bool,
    /// How many records there are in all: the shallowest, and of those at one depth the largest.
    /// Below the response itself, only an object that is about paging is believed.
    pub total: Option<Found<u64>>,
    /// How many pages there are in all.
    pub pages: Option<Found<u64>>,
    /// The paging parameters the answer repeats.
    pub echoes: Vec<Found<u64>>,
}

impl Signs {
    /// The first repeated parameter whose name is one of `names` (as compared: see the lists).
    pub fn echo(&self, names: &[&str]) -> Option<&Found<u64>> {
        names
            .iter()
            .find_map(|name| self.echoes.iter().find(|echo| plain(echo.key()) == *name))
    }

    /// What says that `read` records are not all of them, in the words of the warning.
    pub fn evidence(&self, read: usize) -> Option<String> {
        if let Some(stated) = self.stated(read) {
            return Some(stated);
        }
        let pages = self.pages.as_ref()?;
        let page = self
            .echo(&["page", "currentpage", "pagenumber", "number"])
            .map_or(1, |page| page.value);
        (pages.value > 1 && page < pages.value)
            .then(|| format!("`{}` is {}", pages.named(), pages.value))
    }

    /// The same, of what the response states by itself: a total above `read`, or a next page. A
    /// count of pages is left out, which only says something beside the number of this page.
    fn stated(&self, read: usize) -> Option<String> {
        if let Some(total) = self
            .total
            .as_ref()
            .filter(|total| total.value > read as u64)
        {
            return Some(format!(
                "`{}` is {} and {read} were read",
                total.named(),
                total.value
            ));
        }
        let named = self
            .next_url
            .as_ref()
            .map(Found::named)
            .or_else(|| self.token.as_ref().map(Found::named))
            .or_else(|| self.more.as_ref().map(Found::named));
        named.map(|named| format!("`{named}` in the response"))
    }
}

/// A key name as it is compared.
fn plain(key: &str) -> String {
    let key = key.strip_prefix("@odata.").unwrap_or(key);
    key.chars()
        .filter(|c| !matches!(c, '_' | '-'))
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// Whether a text is an address, absolute or relative, and not a token or a word.
fn is_address(text: &str) -> bool {
    ["http://", "https://", "/", "?", "./"]
        .iter()
        .any(|start| text.starts_with(start))
        || (text.contains('?') && text.contains('=') && !text.contains(char::is_whitespace))
}

/// The signs in the envelope of `body`: its objects down to [`SIGN_DEPTH`] keys, shallowest
/// first, outside the records at `records` (empty when the records are no object of the response).
/// Lists are not entered, but for a list of links.
pub fn signs(body: &Value, records: &[String]) -> Signs {
    let mut signs = Signs::default();
    let Some(root) = body.as_object() else {
        return signs;
    };
    let mut seen = 0;
    let mut level: Vec<(KeyPath, &Map<String, Value>)> = vec![(Vec::new(), root)];
    for depth in 0..=SIGN_DEPTH {
        let mut below = Vec::new();
        for (path, object) in level {
            let parent = path.last().map(|key| plain(key));
            for (key, value) in object {
                seen += 1;
                if seen > MAX_KEYS {
                    return signs;
                }
                let mut at = path.clone();
                at.push(key.clone());
                if !records.is_empty() && at == records {
                    continue;
                }
                let name = plain(key);
                read_sign(&mut signs, &at, &name, parent.as_deref(), value);
                // A total of something else, such as of a facet or of an account, is no total
                // of the list.
                let about_paging = path.is_empty()
                    || parent
                        .as_deref()
                        .is_some_and(|parent| PAGING_HOLDERS.contains(&parent))
                    || holds_paging_sign(object, &name);
                if about_paging && let Some(number) = value.as_u64() {
                    read_count(&mut signs, &at, &name, number);
                }
                match value {
                    Value::Object(inner) if depth < SIGN_DEPTH => below.push((at, inner)),
                    Value::Array(links) if name == "links" => next_link(&mut signs, &at, links),
                    _ => {}
                }
            }
        }
        level = below;
    }
    signs
}

fn found<T>(path: &[String], value: T) -> Found<T> {
    Found {
        path: path.to_vec(),
        value,
    }
}

/// Keep `value` of the key `name` at `path` as the sign it is, unless one of its kind was found.
fn read_sign(signs: &mut Signs, path: &[String], name: &str, parent: Option<&str>, value: &Value) {
    if LINKS.contains(&name) {
        match value {
            Value::String(url) if is_address(url) => {
                signs
                    .next_url
                    .get_or_insert_with(|| found(path, url.clone()));
            }
            Value::Object(link) => {
                if let Some((key, url)) = ["href", "url", "link"].iter().find_map(|key| {
                    let url = link.get(*key)?.as_str()?;
                    is_address(url).then_some((*key, url))
                }) {
                    signs.next_url.get_or_insert_with(|| {
                        let mut path = path.to_vec();
                        path.push(key.to_owned());
                        found(&path, url.to_owned())
                    });
                }
            }
            _ => {}
        }
    }
    let of_next = parent == Some("next") && matches!(name, "after" | "cursor");
    let next_of_paging = name == "next" && parent.is_some_and(|p| PAGING_OBJECTS.contains(&p));
    let token = match value {
        Value::String(token) => !token.is_empty() && !is_address(token),
        Value::Number(number) => number.as_u64().is_some_and(|number| number > 0),
        _ => false,
    };
    let is_token = TOKENS.contains(&name)
        || of_next
        || next_of_paging
        || (name == "next" && value.is_number());
    if token && is_token {
        signs
            .token
            .get_or_insert_with(|| found(path, value.clone()));
    }
    if matches!(name, "cursor" | "after")
        && let Value::String(text) = value
        && !text.is_empty()
        && !is_address(text)
    {
        signs.lead.get_or_insert_with(|| found(path, text.clone()));
    }
    if let Value::Bool(flag) = value {
        if (*flag && FLAGS.contains(&name)) || (!*flag && LAST_FLAGS.contains(&name)) {
            signs.more.get_or_insert_with(|| found(path, *flag));
        } else if FLAGS.contains(&name) || LAST_FLAGS.contains(&name) {
            signs.done = true;
        }
    }
    let Some(number) = value.as_u64() else {
        return;
    };
    // `count` repeats a page size in some APIs, and is the total in others.
    // `number` is the page in an object about one, as in `page.number`.
    let number_of_page = name == "number" && matches!(parent, Some("page" | "pageinfo"));
    if ECHOES.contains(&name) || matches!(name, "count" | "pageindex") || number_of_page {
        signs.echoes.push(found(path, number));
    }
}

/// Keep the total or the page count `name` holds: the shallowest, and of two totals at one depth
/// the larger.
fn read_count(signs: &mut Signs, path: &[String], name: &str, number: u64) {
    if TOTALS.contains(&name)
        && signs
            .total
            .as_ref()
            .is_none_or(|total| path.len() == total.path.len() && number > total.value)
    {
        signs.total = Some(found(path, number));
    }
    if PAGE_COUNTS.contains(&name) {
        signs.pages.get_or_insert_with(|| found(path, number));
    }
}

/// Whether `object` holds a paging sign beside the key `own`: a repeated parameter, a next, a
/// flag or a page count.
fn holds_paging_sign(object: &Map<String, Value>, own: &str) -> bool {
    object.keys().map(|key| plain(key)).any(|name| {
        name != own
            && !TOTALS.contains(&name.as_str())
            && [
                &ECHOES[..],
                &LINKS,
                &TOKENS,
                &FLAGS,
                &LAST_FLAGS,
                &PAGE_COUNTS,
            ]
            .iter()
            .any(|list| list.contains(&name.as_str()))
    })
}

/// The `next` entry of a list of links, such as `[{"rel": "next", "href": …}]`.
fn next_link(signs: &mut Signs, path: &[String], links: &[Value]) {
    let next = links.iter().enumerate().find_map(|(index, link)| {
        (link.get("rel")?.as_str()? == "next").then_some(())?;
        let url = link.get("href")?.as_str()?;
        (!url.is_empty()).then_some((index, url))
    });
    if let Some((index, url)) = next {
        signs.next_url.get_or_insert_with(|| {
            let mut path = path.to_vec();
            path.extend([index.to_string(), "href".to_owned()]);
            Found {
                path,
                value: url.to_owned(),
            }
        });
    }
}

/// How an address a response gave for its next page relates to the request that was answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NextAddress {
    /// Whether a `next_url` paginator can follow it as it is: it starts at the root of the same
    /// origin, so that it means the same from the base URL as from the request.
    pub follows: bool,
    /// The query parameters that differ from those of the request, or that the request lacked.
    pub changed: Vec<(String, String)>,
}

/// Read `next` as the answer to `request`; `None` when either is no address.
pub fn next_address(request: &str, next: &str) -> Option<NextAddress> {
    let request = url::Url::parse(request).ok()?;
    let resolved = request.join(next).ok()?;
    let same_origin = resolved.scheme() == request.scheme()
        && resolved.host_str() == request.host_str()
        && resolved.port_or_known_default() == request.port_or_known_default()
        && resolved.username().is_empty()
        && resolved.password().is_none()
        && resolved.fragment().is_none();
    let absolute = next.starts_with("http://") || next.starts_with("https://");
    let asked: BTreeMap<String, String> = request.query_pairs().into_owned().collect();
    Some(NextAddress {
        follows: same_origin && (absolute || next.starts_with('/')),
        changed: resolved
            .query_pairs()
            .into_owned()
            .filter(|(name, value)| asked.get(name) != Some(value))
            .collect(),
    })
}

/// How a read ended although its last response said there is more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    /// The stream does not paginate, and was read once.
    NotPaginated,
    /// A counted pagination ended on a page shorter than its `page_size`.
    ShortPage,
    /// A cursor pagination ended because the response gave no token.
    NoToken,
}

/// One stream whose read ended although its last response said there is more.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MorePages {
    pub stream: String,
    /// What in the response said so.
    pub evidence: String,
    pub ended: Ended,
}

impl MorePages {
    /// What a person is told. `subject` is what `detect pagination` is given for this Pipeline:
    /// the manifest it reads, by position, with the options that find it.
    pub fn message(&self, subject: &str) -> String {
        if self.ended == Ended::NoToken {
            return format!(
                "The read of stream `{stream}` ended because the response gave no next page token, but the response says there is more ({evidence}), so records can be missing. Check `cursor_path` in the pagination of the stream.",
                stream = self.stream,
                evidence = self.evidence,
            );
        }
        if self.ended == Ended::ShortPage {
            return format!(
                "The read of stream `{stream}` ended on a page shorter than its `page_size`, but the response says there is more ({evidence}), so records can be missing. Set `page_size` in the pagination of the stream to a size the API answers with, or remove it and `limit_param`: the read then ends at the first empty page.",
                stream = self.stream,
                evidence = self.evidence,
            );
        }
        format!(
            "The response of stream `{stream}` shows more pages ({evidence}) and the manifest does not paginate it, so only the first page was read. Run `{cli} detect pagination source {subject} --stream {stream}`.",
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

/// What in a response of `items` records says that there are more, if anything does. `records`
/// is where the records are when they are inside a field of the response; without it only the
/// headers are looked at, because in a response that is itself the record, `total` or `next` may
/// be any field of that record.
pub(crate) fn evidence(
    headers: &BTreeMap<String, String>,
    body: &Value,
    items: usize,
    records: Option<&[String]>,
) -> Option<String> {
    // An empty page is the end, whatever else the response carries.
    if items == 0 {
        return None;
    }
    next_header(headers).or_else(|| signs(body, records?).evidence(items))
}

/// What in the short page that ended a counted read says that there are more, after `read` items
/// in all. See [`evidence`] for `records`.
pub(crate) fn short_page_evidence(
    headers: &BTreeMap<String, String>,
    body: &Value,
    read: usize,
    records: Option<&[String]>,
) -> Option<String> {
    next_header(headers).or_else(|| signs(body, records?).stated(read))
}

/// What in the page that ended a read by tokens says that there are more, after `read` items in
/// all. A response that says in a flag that it is the last is taken at its word. See [`evidence`]
/// for `records`.
pub(crate) fn token_end_evidence(
    headers: &BTreeMap<String, String>,
    body: &Value,
    items: usize,
    read: usize,
    records: Option<&[String]>,
) -> Option<String> {
    if items == 0 {
        return None;
    }
    next_header(headers).or_else(|| {
        let signs = signs(body, records?);
        if signs.done {
            return None;
        }
        signs.stated(read)
    })
}

fn next_header(headers: &BTreeMap<String, String>) -> Option<String> {
    let next_relation = |link: &String| {
        link.split(';')
            .skip(1)
            .any(|part| part.trim().starts_with("rel=\"next\"") || part.trim() == "rel=next")
    };
    headers
        .iter()
        .any(|(name, link)| name.eq_ignore_ascii_case("link") && next_relation(link))
        .then(|| "a `Link` header with rel=next".to_owned())
}

/// How many pages the first page of a stream states, and the limits of the read that saw it.
struct Ahead {
    pages: u64,
    stated: String,
    max_pages: usize,
    max_requests: usize,
}

thread_local! {
    static AHEAD: RefCell<BTreeMap<String, Ahead>> = const { RefCell::new(BTreeMap::new()) };
}

/// Note how many pages the response that holds the first `items` records of `stream` says there
/// are: its count of pages, or its total over the records of this page. See [`evidence`] for
/// `records`. A check or a sample stops early, and [`take_over_limit`] says what a run would meet.
pub(crate) fn note_pages(
    stream: &str,
    body: &Value,
    items: usize,
    records: Option<&[String]>,
    max_pages: usize,
    max_requests: usize,
) {
    let Some(records) = records.filter(|_| items > 0) else {
        return;
    };
    let signs = signs(body, records);
    let stated = if let Some(pages) = &signs.pages {
        (
            pages.value,
            format!("`{}` is {}", pages.named(), pages.value),
        )
    } else if let Some(total) = signs.total.filter(|total| total.value > items as u64) {
        (
            total.value.div_ceil(items as u64),
            format!("`{}` is {}, {items} on a page", total.named(), total.value),
        )
    } else {
        return;
    };
    AHEAD.with(|ahead| {
        ahead
            .borrow_mut()
            .entry(stream.to_owned())
            .or_insert(Ahead {
                pages: stated.0,
                stated: stated.1,
                max_pages,
                max_requests,
            });
    });
}

/// The warning of a check or a sample whose first pages state more pages than a run may read, and
/// so more requests; taken. The limits are those of the run, so the streams are counted together.
pub fn take_over_limit() -> Option<String> {
    let ahead = AHEAD.with(|ahead| std::mem::take(&mut *ahead.borrow_mut()));
    let first = ahead.values().next()?;
    let pages = ahead
        .values()
        .fold(0_u64, |sum, one| sum.saturating_add(one.pages));
    let over: Vec<String> = [
        ("limits.max_pages", first.max_pages),
        ("limits.max_requests", first.max_requests),
    ]
    .into_iter()
    .filter(|(_, limit)| pages > *limit as u64)
    .map(|(key, limit)| format!("{key} ({limit})"))
    .collect();
    if over.is_empty() {
        return None;
    }
    let streams: Vec<String> = ahead
        .iter()
        .map(|(stream, one)| format!("`{stream}`: {}", one.stated))
        .collect();
    Some(format!(
        "The source shows about {pages} pages ({}), and a run stops at {}. Raise what is named (at most 10000) or raise the provider's page size.",
        streams.join("; "),
        over.join(" and "),
    ))
}

#[cfg(test)]
#[path = "../tests/unit/more_pages/tests.rs"]
mod tests;
