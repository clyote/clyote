//! A web page as Markdown, for `html_to_markdown`.
//!
//! What is kept: headings, paragraphs, lists, links with their address, code, tables, quotes and
//! emphasis. What is dropped: comments, hidden elements, and the elements [`Kind::of`] reads as
//! `Raw`, `Dropped` or `Void`. Text is not escaped: the result is as little to be trusted as the
//! page. A link is written when its address is relative or of one of [`SCHEMES`]; a relative one
//! stays relative.
//!
//! The input comes from the web, so it is read as hostile. No tree is built and nothing recurses:
//! the elements that are open are a list of at most [`MAX_DEPTH`], lists and quotes are indented
//! at most [`MAX_SHOWN_LEVELS`] deep, at most [`MAX_MARKS`] emphases and links are open at once,
//! and each link writes its address once. So time and output grow with the input and no faster.
//! Broken markup is read as far as it can be: nothing here fails.

mod entities;
mod tokens;

#[cfg(test)]
#[path = "../tests/unit/html/tests.rs"]
mod tests;

use tokens::{Token, Tokens, attribute};

/// The most elements kept open. What opens below this depth is read without its own formatting,
/// and only counted on the open element of the same name, so that its end tag ends nothing else.
const MAX_DEPTH: usize = 256;
/// The most levels of lists and quotes that the indent of a line shows.
const MAX_SHOWN_LEVELS: usize = 6;
/// The most emphases and links open at once.
const MAX_MARKS: usize = 8;
/// The longest address a link is written with. A longer one leaves its text without a link.
const MAX_ADDRESS_BYTES: usize = 2048;

/// The schemes a link is written with, besides relative addresses. A list of what is refused
/// would have to know every way a renderer of Markdown reads a scheme.
const SCHEMES: [&str; 4] = ["http", "https", "mailto", "tel"];
/// The elements that are not HTML: a drawing and a formula.
const FOREIGN: [&str; 2] = ["svg", "math"];
/// The elements of a drawing or a formula whose content is HTML again.
const HOLDS_HTML: [&str; 8] = [
    "foreignObject",
    "desc",
    "annotation-xml",
    "mi",
    "mo",
    "mn",
    "ms",
    "mtext",
];

/// The elements a browser draws as a box of their own: the words on its two sides are two.
const BOXES: [&str; 6] = ["img", "input", "svg", "canvas", "textarea", "iframe"];

/// What an element does to the text.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    /// An element that changes nothing, and any unknown one.
    Inline,
    /// `html`, `head` and `body`: never kept open, never hidden.
    Root,
    /// An element without content.
    Void,
    Break,
    Rule,
    /// An element whose content is not read at all.
    Raw,
    /// An element whose content is markup that is not text of the page.
    Dropped,
    /// An element a browser shows apart from what stands next to it, on the same line: a choice
    /// of a list, a button.
    Apart,
    Block,
    Paragraph,
    Heading(u8),
    Unordered,
    Ordered,
    Item,
    Definitions,
    Term,
    Definition,
    Quote,
    Pre,
    Code,
    Emphasis,
    Strong,
    Strike,
    Link,
    Table,
    RowGroup,
    Row,
    Cell,
}

impl Kind {
    fn of(name: &str) -> Self {
        let mut lower = [0_u8; 12];
        let Some(word) = lower.get_mut(..name.len()) else {
            return Self::Inline;
        };
        word.copy_from_slice(name.as_bytes());
        word.make_ascii_lowercase();
        match &*word {
            b"html" | b"head" | b"body" => Self::Root,
            b"br" => Self::Break,
            b"hr" => Self::Rule,
            b"area" | b"base" | b"col" | b"embed" | b"img" | b"input" | b"link" | b"meta"
            | b"source" | b"track" | b"wbr" | b"param" | b"keygen" => Self::Void,
            b"script" | b"style" | b"title" | b"textarea" | b"iframe" | b"noembed"
            | b"noframes" | b"noscript" | b"xmp" | b"plaintext" => Self::Raw,
            b"svg" | b"template" | b"canvas" => Self::Dropped,
            b"select" | b"option" | b"optgroup" | b"button" => Self::Apart,
            b"p" => Self::Paragraph,
            b"h1" => Self::Heading(1),
            b"h2" => Self::Heading(2),
            b"h3" => Self::Heading(3),
            b"h4" => Self::Heading(4),
            b"h5" => Self::Heading(5),
            b"h6" => Self::Heading(6),
            b"ul" | b"menu" | b"dir" => Self::Unordered,
            b"ol" => Self::Ordered,
            b"li" => Self::Item,
            b"dl" => Self::Definitions,
            b"dt" => Self::Term,
            b"dd" => Self::Definition,
            b"blockquote" => Self::Quote,
            b"pre" | b"listing" => Self::Pre,
            b"code" | b"kbd" | b"samp" | b"tt" => Self::Code,
            b"em" | b"i" => Self::Emphasis,
            b"strong" | b"b" => Self::Strong,
            b"del" | b"s" | b"strike" => Self::Strike,
            b"a" => Self::Link,
            b"table" => Self::Table,
            b"thead" | b"tbody" | b"tfoot" => Self::RowGroup,
            b"tr" => Self::Row,
            b"td" | b"th" => Self::Cell,
            b"address" | b"article" | b"aside" | b"caption" | b"center" | b"details"
            | b"dialog" | b"div" | b"fieldset" | b"figcaption" | b"figure" | b"footer"
            | b"form" | b"header" | b"hgroup" | b"main" | b"nav" | b"section" | b"summary"
            | b"legend" | b"search" => Self::Block,
            _ => Self::Inline,
        }
    }

    /// Whether the element starts on a line of its own.
    fn is_block(self) -> bool {
        matches!(
            self,
            Self::Block
                | Self::Paragraph
                | Self::Heading(_)
                | Self::Unordered
                | Self::Ordered
                | Self::Item
                | Self::Definitions
                | Self::Term
                | Self::Definition
                | Self::Quote
                | Self::Pre
                | Self::Rule
                | Self::Table
                | Self::RowGroup
                | Self::Row
                | Self::Cell
        )
    }
}

/// What is open in a table past the depth limit, where its elements are not kept, as a browser
/// would have it.
#[derive(Clone, Copy, Default)]
struct Parts {
    /// The caption or a cell: `caption`, `td` or `th`.
    open: Option<&'static str>,
    /// The `thead` or `tfoot` of the rows. Any other row is in a `tbody`, written or not.
    group: Option<&'static str>,
}

impl Parts {
    /// Takes the start tag of `name`.
    fn start(&mut self, name: &str) {
        let among = |names: [&'static str; 3]| {
            names
                .into_iter()
                .find(|other| name.eq_ignore_ascii_case(other))
        };
        if let Some(part) = among(["caption", "td", "th"]) {
            self.open = Some(part);
            if part == "caption" {
                self.group = None;
            }
        } else if let Some(group) = among(["thead", "tbody", "tfoot"]) {
            self.open = None;
            self.group = Some(group);
        } else if name.eq_ignore_ascii_case("tr") {
            self.open = None;
        }
    }

    /// Takes the end tag of `name`: only one that ends what is open leaves it. A cell ends with its
    /// own tag, or that of its row or of the group of its rows; a caption with its own alone.
    fn end(&mut self, name: &str) {
        let is = |other: &str| name.eq_ignore_ascii_case(other);
        let in_cell = matches!(self.open, Some("td" | "th"));
        if self.open.is_some_and(is) || (in_cell && is("tr")) {
            self.open = None;
        } else if is(self.group.unwrap_or("tbody")) {
            if in_cell {
                self.open = None;
            }
            self.group = None;
        }
    }
}

/// An open element.
struct Frame<'a> {
    name: &'a str,
    kind: Kind,
    /// Its content is not shown.
    hides: bool,
    /// It opened inside a hidden element or inside code, so it did nothing.
    silent: bool,
    /// An item: the columns its lines are indented by.
    mark: usize,
    /// A link to a place of the page: where the output was when it opened.
    before: Option<Place>,
    /// A list: the number of its next item, and the items it has had.
    number: i64,
    items: usize,
    /// The elements of its name that opened past the depth limit and have not ended.
    past_limit: usize,
}

/// Where the output is: what is written, and what waits to be written before the next word.
struct Place {
    length: usize,
    words: usize,
    marks: usize,
    newlines: u8,
    space: bool,
    in_line: bool,
    line_quotes: usize,
    marker: String,
    marker_width: usize,
}

/// An emphasis or a link that is open: its two ends in Markdown, and the element it is of.
struct Mark {
    frame: usize,
    opening: &'static str,
    closing: String,
}

/// Code being collected: it is written when its element closes, as only then is it known how many
/// backticks it needs.
struct Capture {
    frame: usize,
    text: String,
    language: String,
    /// A `pre`: its lines are kept.
    block: bool,
}

struct Table {
    /// Written as blocks, as a table that lays a page out is, and not as a Markdown table.
    plain: bool,
    rows: usize,
    cells: usize,
    in_cell: bool,
}

/// The Markdown written so far, and what waits to be written before the next word.
#[derive(Default)]
struct Output {
    text: String,
    newlines: u8,
    space: bool,
    /// The line has its prefix and something after it.
    in_line: bool,
    quotes: usize,
    /// The quote depth of the last line.
    line_quotes: usize,
    /// The columns of the open list items.
    indent: usize,
    /// What the next line starts with: the marker of an item, of a heading, or both.
    marker: String,
    /// The part of `indent` that the marker of an item stands in.
    marker_width: usize,
    headings: usize,
    in_cell: bool,
    /// The words and whole lines written, and where the last word starts in `text`.
    words: usize,
    word_at: usize,
    /// Emphases and links not yet written, as they have no text yet, and those written.
    waiting: Vec<Mark>,
    written: Vec<Mark>,
}

impl Output {
    fn place(&self) -> Place {
        Place {
            length: self.text.len(),
            words: self.words,
            marks: self.written.len(),
            newlines: self.newlines,
            space: self.space,
            in_line: self.in_line,
            line_quotes: self.line_quotes,
            marker: self.marker.clone(),
            marker_width: self.marker_width,
        }
    }

    /// Whether all that was written after `place` is one word, a sign that documentation puts
    /// beside a heading to link to it.
    fn only_a_sign_since(&self, place: &Place) -> bool {
        self.words == place.words + 1
            && self.written.len() == place.marks
            && matches!(self.text.get(self.word_at..), Some("¶" | "#" | "§"))
    }

    /// Takes back what was written after `place`. The break, the space or the marker that stood
    /// before it stands before what comes next.
    fn return_to(&mut self, place: Place) {
        self.text.truncate(place.length);
        self.newlines = self.newlines.max(place.newlines);
        self.space |= place.space;
        self.in_line = place.in_line;
        self.line_quotes = place.line_quotes;
        if self.marker.is_empty() {
            self.marker = place.marker;
            self.marker_width = place.marker_width;
        }
    }

    /// Everything is on one line: in a heading and in a table cell.
    fn flat(&self) -> bool {
        self.headings > 0 || self.in_cell
    }

    /// Writes the ends of the emphases and links that are written, the last first.
    fn end_marks(&mut self) {
        while let Some(mark) = self.written.pop() {
            self.text.push_str(&mark.closing);
        }
    }

    /// Ends the marks of the element `frame` and of those above it.
    fn end_marks_of(&mut self, frame: usize) {
        while let Some(mark) = self.written.pop_if(|mark| mark.frame >= frame) {
            self.text.push_str(&mark.closing);
        }
        self.waiting.retain(|mark| mark.frame < frame);
    }

    fn mark(&mut self, mark: Mark) {
        let mut open = self.waiting.iter().chain(&self.written);
        if self.waiting.len() + self.written.len() < MAX_MARKS
            && !open.any(|other| other.opening == mark.opening)
        {
            self.waiting.push(mark);
        }
    }

    /// A break of `newlines` lines before what comes next: 1 starts a line, 2 leaves a blank one.
    fn block(&mut self, newlines: u8) {
        // An item that has no text yet keeps its marker on the line of its first word.
        if !self.marker.is_empty() {
            return;
        }
        if self.flat() {
            self.space = true;
            return;
        }
        self.end_marks();
        self.space = false;
        self.newlines = self.newlines.max(newlines);
    }

    fn line_break(&mut self) {
        let newlines = if self.newlines > 0 { 2 } else { 1 };
        self.block(newlines);
    }

    /// Brings the output to where the next word goes.
    fn open_line(&mut self) {
        if self.newlines > 0 {
            if !self.text.is_empty() {
                self.text.push('\n');
                if self.newlines > 1 {
                    for _ in 0..self.line_quotes.min(self.quotes).min(MAX_SHOWN_LEVELS) {
                        self.text.push('>');
                    }
                    self.text.push('\n');
                }
            }
            self.newlines = 0;
            self.in_line = false;
        }
        if !self.in_line {
            for _ in 0..self.quotes.min(MAX_SHOWN_LEVELS) {
                self.text.push_str("> ");
            }
            let indent = self
                .indent
                .saturating_sub(self.marker_width)
                .min(MAX_SHOWN_LEVELS * 4);
            for _ in 0..indent {
                self.text.push(' ');
            }
            self.text.push_str(&self.marker);
            self.marker.clear();
            self.marker_width = 0;
            self.line_quotes = self.quotes;
            self.in_line = true;
            self.space = false;
        }
    }

    /// Writes `text` as it is, with no emphasis or link opened before it.
    fn raw(&mut self, text: &str) {
        self.words += 1;
        self.open_line();
        if self.space {
            self.text.push(' ');
            self.space = false;
        }
        self.text.push_str(text);
    }

    fn word(&mut self, word: &str) {
        self.open_line();
        if self.space {
            self.text.push(' ');
            self.space = false;
        }
        for mark in self.waiting.drain(..) {
            self.text.push_str(mark.opening);
            self.written.push(mark);
        }
        self.words += 1;
        self.word_at = self.text.len();
        if self.in_cell && word.contains('|') {
            self.text.push_str(&word.replace('|', "\\|"));
        } else {
            self.text.push_str(word);
        }
    }

    /// Writes `line` as a line of its own, as the lines of a code block and of a table are.
    fn whole_line(&mut self, line: &str) {
        self.words += 1;
        self.newlines = self.newlines.max(1);
        self.open_line();
        if line.is_empty() {
            while self.text.ends_with(' ') {
                self.text.pop();
            }
        } else {
            self.text.push_str(line);
        }
    }

    /// Text of the page: runs of white space become one space.
    fn words(&mut self, text: &str) {
        for (at, piece) in text.split(char::is_whitespace).enumerate() {
            if at > 0 {
                self.space = true;
            }
            if piece.chars().any(is_noise) {
                let clean: String = piece.chars().filter(|&c| !is_noise(c)).collect();
                if !clean.is_empty() {
                    self.word(&clean);
                }
            } else if !piece.is_empty() {
                self.word(piece);
            }
        }
    }
}

/// A character that is no text: a control character, a soft hyphen, a zero-width space.
fn is_noise(c: char) -> bool {
    (c.is_control() && !c.is_whitespace()) || matches!(c, '\u{ad}' | '\u{200b}' | '\u{feff}')
}

fn longest_backticks(text: &str) -> usize {
    text.split(|c| c != '`').map(str::len).max().unwrap_or(0)
}

/// The language a `class` names, as `language-rust` and `lang-rust` do.
fn language(attributes: &str) -> String {
    attribute(attributes, "class")
        .into_iter()
        .flat_map(str::split_ascii_whitespace)
        .find_map(|class| {
            class
                .strip_prefix("language-")
                .or_else(|| class.strip_prefix("lang-"))
        })
        .filter(|name| {
            name.len() <= 32
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+-#._".contains(&b))
        })
        .unwrap_or_default()
        .to_owned()
}

/// Whether the attributes of an element say that its content is not shown.
fn is_hidden(name: &str, attributes: &str) -> bool {
    // A popover is shown only once a script opens it, whatever the value of the attribute.
    if attribute(attributes, "hidden").is_some_and(|v| !v.eq_ignore_ascii_case("until-found"))
        || attribute(attributes, "popover").is_some()
        || attribute(attributes, "aria-hidden").is_some_and(|v| v.eq_ignore_ascii_case("true"))
        || (name.eq_ignore_ascii_case("dialog") && attribute(attributes, "open").is_none())
    {
        return true;
    }
    attribute(attributes, "style").is_some_and(|style| {
        entities::decode(style, true).split(';').any(|declaration| {
            let plain: String = declaration
                .chars()
                .filter(|c| !c.is_whitespace())
                .map(|c| c.to_ascii_lowercase())
                .collect();
            plain.starts_with("display:none") || plain.starts_with("visibility:hidden")
        })
    })
}

/// Where a link goes.
enum Address {
    /// To another page, or another thing: the address as Markdown takes it.
    Elsewhere(String),
    /// To a place of the same page.
    Here,
    /// Nowhere that can be written.
    None,
}

fn address(attributes: &str) -> Address {
    let Some(href) = attribute(attributes, "href") else {
        return Address::None;
    };
    if href.len() > MAX_ADDRESS_BYTES {
        return Address::None;
    }
    // Judged as what will be written: a browser reads `java\nscript:` as `javascript:`.
    let href: String = entities::decode(href, true)
        .chars()
        .filter(|c| !c.is_control())
        .collect();
    let href = href.trim();
    if href.starts_with('#') {
        return Address::Here;
    }
    // A `:` before the first `/`, `?` or `#` ends a scheme; without one the address is relative.
    let start = href.split(['/', '?', '#']).next().unwrap_or_default();
    let refused = start
        .split_once(':')
        .is_some_and(|(scheme, _)| !SCHEMES.iter().any(|s| scheme.eq_ignore_ascii_case(s)));
    if href.is_empty() || refused {
        return Address::None;
    }
    let mut written = String::with_capacity(href.len());
    for (at, c) in href.char_indices() {
        match c {
            ' ' => written.push_str("%20"),
            '(' => written.push_str("%28"),
            ')' => written.push_str("%29"),
            '<' => written.push_str("%3C"),
            '>' => written.push_str("%3E"),
            // What a renderer of Markdown would read as another character, such as the `:` of a
            // scheme: an escape, and a reference that is left after one decoding.
            '\\' => written.push_str("%5C"),
            '`' => written.push_str("%60"),
            '&' if starts_reference(&href[at + 1..]) => written.push_str("%26"),
            c => written.push(c),
        }
    }
    Address::Elsewhere(written)
}

/// Whether `text`, after a `&`, is read as a character reference: `#` and a number, with or
/// without its `;`, or a name and `;`.
fn starts_reference(text: &str) -> bool {
    let Some(number) = text.strip_prefix('#') else {
        let name = text.bytes().take_while(u8::is_ascii_alphanumeric).count();
        return name > 0 && text.as_bytes().get(name) == Some(&b';');
    };
    match number.strip_prefix(['x', 'X']) {
        Some(hex) => hex.starts_with(|c: char| c.is_ascii_hexdigit()),
        None => number.starts_with(|c: char| c.is_ascii_digit()),
    }
}

struct Converter<'a> {
    tokens: Tokens<'a>,
    stack: Vec<Frame<'a>>,
    /// The open elements that hide their content.
    hidden: usize,
    /// Inside a hidden element, the tables that opened past the depth limit and have not ended,
    /// with what is open in each.
    unkept_tables: Vec<Parts>,
    /// The templates that opened there likewise.
    unkept_templates: usize,
    /// What is open in the innermost kept table where it is past the depth limit.
    kept_parts: Parts,
    lists: usize,
    tables: Vec<Table>,
    capture: Option<Capture>,
    out: Output,
    /// The page is XHTML: it starts with an XML declaration.
    xml: bool,
    /// The most bytes of text held, and whether that was passed, so that reading stops.
    limit: usize,
    over: bool,
}

impl<'a> Converter<'a> {
    fn new(html: &'a str, limit: usize) -> Self {
        Self {
            tokens: Tokens::new(html),
            stack: Vec::new(),
            hidden: 0,
            unkept_tables: Vec::new(),
            unkept_templates: 0,
            kept_parts: Parts::default(),
            lists: 0,
            tables: Vec::new(),
            capture: None,
            out: Output::default(),
            xml: html
                .trim_start_matches(|c: char| c == '\u{feff}' || c.is_whitespace())
                .starts_with("<?xml"),
            limit,
            over: false,
        }
    }

    /// The bytes of text held: what is written and the code that waits to be.
    fn held(&self) -> usize {
        let waiting = self
            .capture
            .as_ref()
            .map_or(0, |capture| capture.text.len());
        self.out.text.len().saturating_add(waiting)
    }

    /// Whether `more` bytes can be held too. When they cannot, the page is read no further.
    fn room_for(&mut self, more: usize) -> bool {
        self.over |= self.held().saturating_add(more) > self.limit;
        !self.over
    }

    /// Reads the page. `false` when its Markdown passes the limit.
    fn read(&mut self) -> bool {
        while let Some(token) = self.tokens.next() {
            match token {
                Token::Text(text) => self.text(text),
                Token::Start {
                    name,
                    attributes,
                    self_closing,
                } => self.start(name, attributes, self_closing),
                Token::End(name) => self.end(name),
            }
            if !self.room_for(0) {
                return false;
            }
        }
        self.close_to(0);
        self.out.end_marks();
        !self.over
    }

    /// Keeps the words apart where a box that is shown stands between them. Code is verbatim.
    fn keep_apart(&mut self, name: &str, attributes: &str) {
        let shown = self.hidden == 0
            && self.capture.is_none()
            && BOXES.iter().any(|boxed| name.eq_ignore_ascii_case(boxed))
            && !is_hidden(name, attributes)
            && !(name.eq_ignore_ascii_case("input")
                && attribute(attributes, "type")
                    .is_some_and(|kind| kind.eq_ignore_ascii_case("hidden")));
        self.out.space |= shown;
    }

    /// Whether a tag stands in a drawing or a formula, or starts one.
    fn is_foreign(&self, name: &str) -> bool {
        let is_one = |name: &str, list: &[&str]| list.iter().any(|n| name.eq_ignore_ascii_case(n));
        is_one(name, &FOREIGN)
            || self
                .stack
                .iter()
                .rev()
                .find_map(|open| {
                    let foreign = is_one(open.name, &FOREIGN);
                    (foreign || is_one(open.name, &HOLDS_HTML)).then_some(foreign)
                })
                .unwrap_or(false)
    }

    fn start(&mut self, name: &'a str, attributes: &'a str, self_closing: bool) {
        let kind = Kind::of(name);
        // `/>` ends an element in XML and in a drawing or a formula. In HTML it says nothing:
        // `<script/>` starts a script, as a browser reads it.
        let whole = self_closing && (self.xml || self.is_foreign(name));
        self.keep_apart(name, attributes);
        match kind {
            Kind::Root => return,
            Kind::Raw => {
                if !whole {
                    self.tokens.skip_raw(name);
                }
                return;
            }
            Kind::Dropped if whole => return,
            _ => {}
        }
        // Past the limit, inside a hidden element, the lists and tables that keep an end from
        // being implied may not be open here: nothing is, so that nothing hidden is shown.
        if !(self.hidden > 0 && self.stack.len() >= MAX_DEPTH) {
            self.imply(kind);
        }
        let silent = self.hidden > 0 || self.capture.is_some();
        if let Some(capture) = &mut self.capture {
            // The lines of highlighted code are often one element each.
            let line = kind == Kind::Break || (kind.is_block() && !capture.text.ends_with('\n'));
            if self.hidden == 0 && line && !capture.text.is_empty() {
                capture.text.push(if capture.block { '\n' } else { ' ' });
            }
            if kind == Kind::Code && capture.block && capture.language.is_empty() {
                capture.language = language(attributes);
            }
        }
        match kind {
            Kind::Void => return,
            Kind::Break => {
                if !silent {
                    self.out.line_break();
                }
                return;
            }
            Kind::Rule => {
                if !silent && !is_hidden(name, attributes) {
                    if self.out.flat() {
                        self.out.space = true;
                    } else {
                        self.out.block(2);
                        self.out.raw("---");
                        self.out.block(2);
                    }
                }
                return;
            }
            _ => {}
        }
        let hides = kind == Kind::Dropped || is_hidden(name, attributes);
        // Past the depth limit only the first hidden element is still kept, to hide its text.
        if self.stack.len() >= MAX_DEPTH && !(hides && self.hidden == 0) {
            if !silent && kind.is_block() {
                self.out.block(2);
            }
            self.out.space |= !silent && kind == Kind::Apart;
            if !whole {
                self.count_unkept(name, kind);
            }
            return;
        }
        let mut frame = Frame {
            name,
            kind,
            hides,
            silent,
            mark: 0,
            before: None,
            number: 1,
            items: 0,
            past_limit: 0,
        };
        if hides {
            self.hidden += 1;
        } else if !silent {
            self.open(&mut frame, attributes);
        }
        match kind {
            Kind::Table => self.kept_parts = Parts::default(),
            Kind::RowGroup => self.kept_parts.start(name),
            _ => {}
        }
        self.stack.push(frame);
        if whole {
            self.close_to(self.stack.len() - 1);
        }
    }

    /// Takes note of an element that opened past the depth limit and is not kept, so that its
    /// end tag ends nothing else.
    fn count_unkept(&mut self, name: &str, kind: Kind) {
        if self.hidden > 0 && name.eq_ignore_ascii_case("template") {
            self.unkept_templates += 1;
        } else if self.unkept_templates > 0 {
            // Its end tag ends nothing while the template is open.
        } else if self.hidden > 0 && kind == Kind::Table {
            match self.unkept_tables.last() {
                // Outside the cells and the caption of a table, it takes that table's place.
                Some(parts) if parts.open.is_none() => {}
                None if self.table_to_replace() => {}
                _ => self.unkept_tables.push(Parts::default()),
            }
        } else {
            self.unkept_tables
                .last_mut()
                .unwrap_or(&mut self.kept_parts)
                .start(name);
            if self.unkept_tables.is_empty()
                && let Some(at) = self.ended_by(name, kind)
            {
                self.stack[at].past_limit += 1;
            }
        }
    }

    /// Whether the end tag of `name` stands in a table or a template that is not kept, and so
    /// ends nothing that is.
    fn ends_unkept(&mut self, name: &str, kind: Kind) -> bool {
        let template = name.eq_ignore_ascii_case("template");
        if self.unkept_templates > 0 {
            self.unkept_templates -= usize::from(template);
            return true;
        }
        self.unkept_tables
            .last_mut()
            .unwrap_or(&mut self.kept_parts)
            .end(name);
        if self.unkept_tables.is_empty() {
            return false;
        }
        // A template that is open around the tables ends them with itself.
        if template {
            self.unkept_tables.clear();
            return false;
        }
        if kind == Kind::Table {
            self.unkept_tables.pop();
        }
        true
    }

    /// Whether the innermost kept table is open outside its cells and its caption: a `table` that
    /// starts there ends it, as in a browser.
    fn table_to_replace(&self) -> bool {
        if self.stack.len() >= MAX_DEPTH && self.kept_parts.open.is_some() {
            return false;
        }
        self.stack
            .iter()
            .rev()
            .find(|open| {
                open.hides
                    || matches!(
                        open.kind,
                        Kind::Table | Kind::RowGroup | Kind::Row | Kind::Cell
                    )
                    || open.name.eq_ignore_ascii_case("caption")
            })
            .is_some_and(|open| {
                open.kind == Kind::Table
                    || (!open.hides && matches!(open.kind, Kind::RowGroup | Kind::Row))
            })
    }

    /// What an element that is shown does where it opens.
    fn open(&mut self, frame: &mut Frame<'a>, attributes: &'a str) {
        let index = self.stack.len();
        match frame.kind {
            Kind::Apart => self.out.space = true,
            Kind::Block | Kind::Paragraph | Kind::Definitions | Kind::Term => self.out.block(2),
            Kind::Definition => self.out.block(1),
            Kind::Heading(level) => {
                self.leave_table();
                self.out.block(2);
                // Where all is on one line no line will start with the marker, and one that waits
                // would keep the breaks after it from being written.
                if !self.out.flat() {
                    for _ in 0..level {
                        self.out.marker.push('#');
                    }
                    self.out.marker.push(' ');
                }
                self.out.headings += 1;
            }
            Kind::Unordered | Kind::Ordered => {
                self.out.block(if self.lists == 0 { 2 } else { 1 });
                self.lists += 1;
                frame.number = attribute(attributes, "start")
                    .and_then(|start| start.trim().parse().ok())
                    .unwrap_or(1);
            }
            Kind::Item => {
                let list = self
                    .stack
                    .iter_mut()
                    .rev()
                    .find(|open| matches!(open.kind, Kind::Unordered | Kind::Ordered));
                let mut marker = "- ".to_owned();
                let mut first = false;
                if let Some(list) = list {
                    first = list.items == 0;
                    list.items += 1;
                    if list.kind == Kind::Ordered {
                        marker = format!("{}. ", list.number);
                        list.number = list.number.saturating_add(1);
                    }
                }
                // As for a heading: in a cell or a heading an item has no line of its own.
                if self.out.flat() {
                    self.out.space = true;
                    return;
                }
                self.out.marker.clear();
                self.out.block(1);
                // The items of a list are on lines that follow each other.
                if !first {
                    self.out.newlines = self.out.newlines.min(1);
                }
                frame.mark = marker.len();
                self.out.indent += marker.len();
                self.out.marker_width = marker.len();
                self.out.marker = marker;
            }
            Kind::Quote => {
                self.out.block(2);
                self.out.quotes += 1;
            }
            Kind::Pre | Kind::Code => {
                let block = frame.kind == Kind::Pre;
                if block {
                    self.out.block(2);
                }
                self.capture = Some(Capture {
                    frame: index,
                    text: String::new(),
                    language: language(attributes),
                    block,
                });
            }
            Kind::Emphasis => self.emphasis(index, "*"),
            Kind::Strong => self.emphasis(index, "**"),
            Kind::Strike => self.emphasis(index, "~~"),
            Kind::Link => match address(attributes) {
                Address::Elsewhere(address) => self.out.mark(Mark {
                    frame: index,
                    opening: "[",
                    closing: format!("]({address})"),
                }),
                Address::Here => frame.before = Some(self.out.place()),
                Address::None => {}
            },
            Kind::Table => {
                self.leave_table();
                self.out.block(2);
                let layout = attribute(attributes, "role").is_some_and(|role| {
                    role.eq_ignore_ascii_case("presentation") || role.eq_ignore_ascii_case("none")
                });
                self.tables.push(Table {
                    plain: layout || self.out.flat(),
                    rows: 0,
                    cells: 0,
                    in_cell: false,
                });
            }
            Kind::Row => match self.tables.last() {
                Some(table) if !table.plain => self.end_row(),
                _ => self.out.block(1),
            },
            Kind::Cell => match self.tables.last_mut() {
                Some(table) if !table.plain => {
                    let first = table.cells == 0;
                    let rows = table.rows;
                    table.cells += 1;
                    table.in_cell = true;
                    self.out.in_cell = false;
                    if first {
                        self.out.end_marks();
                        let newlines = if rows == 0 { 2 } else { 1 };
                        if self.out.marker.is_empty() {
                            self.out.newlines = self.out.newlines.max(newlines);
                        }
                        self.out.raw("|");
                    }
                    self.out.space = true;
                    self.out.in_cell = true;
                }
                _ => self.out.block(1),
            },
            Kind::Inline
            | Kind::Root
            | Kind::Void
            | Kind::Break
            | Kind::Rule
            | Kind::Raw
            | Kind::Dropped
            | Kind::RowGroup => {}
        }
    }

    fn emphasis(&mut self, frame: usize, ends: &'static str) {
        self.out.mark(Mark {
            frame,
            opening: ends,
            closing: ends.to_owned(),
        });
    }

    /// A table cell that holds a heading or a table is one that lays the page out: its table is
    /// written as blocks from here on.
    fn leave_table(&mut self) {
        if let Some(table) = self.tables.last_mut()
            && table.in_cell
            && !table.plain
        {
            table.plain = true;
            table.in_cell = false;
            self.out.in_cell = false;
            // A cell that has no text yet leaves no `|` behind.
            let text = &mut self.out.text;
            if text == "|" || text.ends_with("\n|") {
                text.pop();
                text.truncate(text.trim_end().len());
                self.out.in_line = false;
            }
            self.out.block(2);
        }
    }

    /// Ends the row being written; the first one of a table is followed by the line that makes it
    /// the header.
    fn end_row(&mut self) {
        let Some(table) = self.tables.last_mut() else {
            return;
        };
        if table.plain || table.cells == 0 {
            return;
        }
        let (cells, first) = (table.cells, table.rows == 0);
        table.cells = 0;
        table.rows += 1;
        if first {
            let line = format!("|{}", " --- |".repeat(cells));
            self.out.whole_line(&line);
        }
    }

    /// The end tags that a start tag stands for: a paragraph ends where a block starts, an item
    /// where the next one does, and so on.
    fn imply(&mut self, kind: Kind) {
        use Kind::{Cell, Definition, Definitions, Table, Term};
        if kind.is_block() {
            self.close_nearest(|k| k == Kind::Paragraph, |k| matches!(k, Table | Cell));
            self.close_nearest(|k| k == Kind::Code, Kind::is_block);
        }
        if matches!(
            kind,
            Kind::Paragraph
                | Kind::Heading(_)
                | Kind::Unordered
                | Kind::Ordered
                | Kind::Quote
                | Kind::Pre
                | Table
        ) {
            self.close_nearest(
                |k| matches!(k, Kind::Heading(_)),
                |k| matches!(k, Table | Cell),
            );
        }
        match kind {
            Kind::Item => self.close_nearest(
                |k| k == Kind::Item,
                |k| matches!(k, Kind::Unordered | Kind::Ordered | Table | Cell),
            ),
            Term | Definition => self.close_nearest(
                |k| matches!(k, Term | Definition),
                |k| matches!(k, Definitions | Table | Cell),
            ),
            Kind::Row => self.close_nearest(|k| k == Kind::Row, |k| k == Table),
            Cell => self.close_nearest(|k| k == Cell, |k| matches!(k, Kind::Row | Table)),
            Kind::RowGroup => {
                self.close_nearest(|k| k == Kind::Row, |k| k == Table);
                self.close_nearest(|k| k == Kind::RowGroup, |k| k == Table);
            }
            Kind::Link => self.close_nearest(|k| k == Kind::Link, |k| matches!(k, Table | Cell)),
            Table if self.table_to_replace() => {
                self.close_nearest(|k| k == Table, |k| k == Cell);
            }
            _ => {}
        }
    }

    /// Closes the nearest open element that `wanted` accepts, unless one that `stop` accepts is
    /// nearer, or one that hides its content: what is hidden ends nothing around it, so that none
    /// of it is shown. A hidden element that is itself the one wanted ends.
    fn close_nearest(&mut self, wanted: impl Fn(Kind) -> bool, stop: impl Fn(Kind) -> bool) {
        let nearest = self
            .stack
            .iter()
            .rposition(|open| wanted(open.kind) || stop(open.kind) || open.hides);
        if let Some(at) = nearest
            && wanted(self.stack[at].kind)
        {
            self.close_to(at);
        }
    }

    /// The open element that the end tag of `name` ends.
    fn ended_by(&self, name: &str, kind: Kind) -> Option<usize> {
        let closes = |open: &Frame<'a>| {
            open.name.eq_ignore_ascii_case(name)
                || matches!((open.kind, kind), (Kind::Heading(_), Kind::Heading(_)))
        };
        // A stray end tag inside a table does not close what the table is in, and one inside a
        // template nothing around it.
        let stops = |open: &Frame<'a>| {
            open.name.eq_ignore_ascii_case("template")
                || match kind {
                    Kind::Table => false,
                    Kind::RowGroup | Kind::Row | Kind::Cell => open.kind == Kind::Table,
                    _ => matches!(open.kind, Kind::Table | Kind::Cell),
                }
        };
        self.stack
            .iter()
            .rposition(|open| closes(open) || stops(open))
            .filter(|&at| closes(&self.stack[at]))
    }

    fn end(&mut self, name: &str) {
        let kind = Kind::of(name);
        match kind {
            // What follows `</body>` is still read.
            Kind::Root => return,
            Kind::Break => return self.start("br", "", false),
            _ => {}
        }
        if self.ends_unkept(name, kind) {
            return;
        }
        if let Some(at) = self.ended_by(name, kind) {
            match self.stack[at].past_limit.checked_sub(1) {
                Some(left) => {
                    self.stack[at].past_limit = left;
                    self.end_of_unkept(kind);
                }
                None => self.close_to(at),
            }
            return;
        }
        // Past the limit, what has no open element of its name was not counted either.
        if kind == Kind::Paragraph || self.stack.len() >= MAX_DEPTH {
            self.end_of_unkept(kind);
        }
    }

    /// The break or the space where an element ends that is not one of those kept open.
    fn end_of_unkept(&mut self, kind: Kind) {
        if self.hidden == 0 && self.capture.is_none() {
            if kind.is_block() {
                self.out.block(2);
            }
            self.out.space |= kind == Kind::Apart;
        }
    }

    /// Closes the element at `at` of the stack and those above it, the last first.
    fn close_to(&mut self, at: usize) {
        while self.stack.len() > at {
            let Some(mut frame) = self.stack.pop() else {
                return;
            };
            let index = self.stack.len();
            if let Some(capture) = self.capture.take_if(|capture| capture.frame == index) {
                self.code(&capture);
            }
            if frame.hides {
                self.hidden = self.hidden.saturating_sub(1);
            } else if !frame.silent {
                self.close(&mut frame, index);
            }
        }
    }

    /// What an element that is shown does where it closes.
    fn close(&mut self, frame: &mut Frame<'a>, index: usize) {
        match frame.kind {
            Kind::Apart => self.out.space = true,
            Kind::Block | Kind::Paragraph | Kind::Definitions => self.out.block(2),
            Kind::Term | Kind::Definition | Kind::Pre => self.out.block(1),
            Kind::Heading(_) => {
                self.out.headings = self.out.headings.saturating_sub(1);
                self.out.marker.clear();
                self.out.block(2);
            }
            Kind::Unordered | Kind::Ordered => {
                self.lists = self.lists.saturating_sub(1);
                self.out.block(if self.lists == 0 { 2 } else { 1 });
            }
            Kind::Item => {
                // An item without a marker changed neither the indent nor what waits.
                if frame.mark > 0 {
                    self.out.indent = self.out.indent.saturating_sub(frame.mark);
                    self.out.marker.clear();
                    self.out.marker_width = 0;
                }
                self.out.block(1);
            }
            Kind::Quote => {
                self.out.block(2);
                self.out.quotes = self.out.quotes.saturating_sub(1);
            }
            Kind::Emphasis | Kind::Strong | Kind::Strike => self.out.end_marks_of(index),
            Kind::Link => {
                self.out.end_marks_of(index);
                if let Some(before) = frame.before.take()
                    && self.out.only_a_sign_since(&before)
                {
                    self.out.return_to(before);
                }
            }
            Kind::Table => {
                self.end_row();
                self.tables.pop();
                self.out.in_cell = self.tables.last().is_some_and(|t| t.in_cell && !t.plain);
                self.out.block(2);
            }
            Kind::Row | Kind::RowGroup => self.end_row(),
            Kind::Cell => match self.tables.last_mut() {
                Some(table) if !table.plain && table.in_cell => {
                    table.in_cell = false;
                    self.out.end_marks();
                    self.out.space = true;
                    self.out.raw("|");
                    self.out.in_cell = false;
                }
                _ => self.out.block(1),
            },
            Kind::Inline
            | Kind::Root
            | Kind::Void
            | Kind::Break
            | Kind::Rule
            | Kind::Raw
            | Kind::Dropped
            | Kind::Code => {}
        }
    }

    /// Writes the code of an element that closed, when it has room: what it becomes is measured
    /// before it is made, as indents, quotes and backticks make it many times the code.
    fn code(&mut self, capture: &Capture) {
        let text: String = capture
            .text
            .chars()
            .filter(|&c| c == '\n' || c == '\t' || (!is_noise(c) && c != '\r'))
            .collect();
        if capture.block && !self.out.flat() {
            let text = text.strip_prefix('\n').unwrap_or(&text).trim_end();
            if text.is_empty() {
                return;
            }
            let ticks = longest_backticks(text).max(2) + 1;
            if !self.room_for(text.len().saturating_add(ticks.saturating_mul(2))) {
                return;
            }
            let fence = "`".repeat(ticks);
            self.out.block(2);
            self.out.whole_line(&format!("{fence}{}", capture.language));
            for line in text.split('\n') {
                if !self.room_for(line.len()) {
                    return;
                }
                self.out.whole_line(line);
            }
            self.out.whole_line(&fence);
            self.out.block(2);
            return;
        }
        let spaced_before = text.starts_with(char::is_whitespace);
        let spaced_after = text.ends_with(char::is_whitespace);
        let mut code = String::with_capacity(text.len());
        for word in text.split_whitespace() {
            if !code.is_empty() {
                code.push(' ');
            }
            code.push_str(word);
        }
        self.out.space |= spaced_before;
        let ticks = longest_backticks(&code) + 1;
        if !code.is_empty() && self.room_for(code.len().saturating_add(ticks.saturating_mul(2))) {
            let fence = "`".repeat(ticks);
            let pad = if code.starts_with('`') || code.ends_with('`') {
                " "
            } else {
                ""
            };
            self.out.word(&format!("{fence}{pad}{code}{pad}{fence}"));
        }
        self.out.space |= spaced_after;
    }

    fn text(&mut self, text: &str) {
        if self.hidden > 0 {
            return;
        }
        let text = entities::decode(text, false);
        if self.capture.is_none() {
            self.out.words(&text);
        } else if self.room_for(text.len())
            && let Some(capture) = &mut self.capture
        {
            capture.text.push_str(&text);
        }
    }
}

/// `html` as Markdown, or `None` when the Markdown passes `max_bytes`. Nothing else fails:
/// markup that is broken is read as far as it can be.
pub(crate) fn to_markdown(html: &str, max_bytes: usize) -> Option<String> {
    let mut converter = Converter::new(html, max_bytes);
    if !converter.read() {
        return None;
    }
    let mut markdown = converter.out.text;
    markdown.truncate(markdown.trim_end().len());
    (markdown.len() <= max_bytes).then_some(markdown)
}
