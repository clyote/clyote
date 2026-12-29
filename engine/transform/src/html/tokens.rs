//! HTML as a flat list of tags and text. No tree is built and nothing recurses: every byte of the
//! input is looked at a bounded number of times, whatever the input is.

/// One piece of a document. Text and attribute values are as written: character references are
/// decoded by the caller.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Token<'a> {
    Text(&'a str),
    Start {
        name: &'a str,
        attributes: &'a str,
        self_closing: bool,
    },
    End(&'a str),
}

/// The tokens of a document, in order. Comments, doctypes and processing instructions are not
/// tokens. A tag that the document ends inside of is dropped, as a browser drops it.
pub(super) struct Tokens<'a> {
    html: &'a str,
    at: usize,
}

impl<'a> Tokens<'a> {
    pub(super) fn new(html: &'a str) -> Self {
        Self { html, at: 0 }
    }

    /// Passes over the content of an element whose content is not markup (`script`, `style`), up
    /// to its end tag, and over the end tag. Without one, the rest of the document is its content.
    pub(super) fn skip_raw(&mut self, name: &str) {
        let bytes = self.html.as_bytes();
        let mut from = self.at;
        while let Some(found) = self.html[from..].find("</") {
            let open = from + found;
            let after = open + 2 + name.len();
            let named = bytes
                .get(open + 2..after)
                .is_some_and(|word| word.eq_ignore_ascii_case(name.as_bytes()));
            let delimited = bytes
                .get(after)
                .is_some_and(|byte| byte.is_ascii_whitespace() || matches!(byte, b'/' | b'>'));
            if named && delimited {
                self.at = self.html[after..]
                    .find('>')
                    .map_or(bytes.len(), |end| after + end + 1);
                return;
            }
            from = open + 2;
        }
        self.at = bytes.len();
    }

    /// Passes over everything up to and including the next `end`, or the whole rest.
    fn skip_past(&mut self, from: usize, end: &str) {
        self.at = self.html[from..]
            .find(end)
            .map_or(self.html.len(), |found| from + found + end.len());
    }

    /// The tag that opens at `self.at`, where a letter follows `<` or `</`. `None` when the
    /// document ends inside it.
    fn tag(&mut self, closing: bool) -> Option<Token<'a>> {
        let bytes = self.html.as_bytes();
        let start = self.at + if closing { 2 } else { 1 };
        let mut at = start;
        while at < bytes.len()
            && !bytes[at].is_ascii_whitespace()
            && !matches!(bytes[at], b'/' | b'>')
        {
            at += 1;
        }
        let name = &self.html[start..at];
        let attributes_start = at;
        let mut self_closing = false;
        loop {
            while at < bytes.len() && (bytes[at].is_ascii_whitespace() || bytes[at] == b'/') {
                self_closing = bytes[at] == b'/';
                at += 1;
            }
            match bytes.get(at) {
                None => {
                    self.at = bytes.len();
                    return None;
                }
                Some(b'>') => break,
                Some(_) => {
                    self_closing = false;
                    if attribute_at(self.html, &mut at).is_none() {
                        self.at = bytes.len();
                        return None;
                    }
                }
            }
        }
        let attributes = &self.html[attributes_start..at];
        self.at = at + 1;
        Some(if closing {
            Token::End(name)
        } else {
            Token::Start {
                name,
                attributes,
                self_closing,
            }
        })
    }
}

impl<'a> Iterator for Tokens<'a> {
    type Item = Token<'a>;

    fn next(&mut self) -> Option<Token<'a>> {
        let bytes = self.html.as_bytes();
        while self.at < bytes.len() {
            let start = self.at;
            if bytes[start] != b'<' {
                let end = self.html[start..]
                    .find('<')
                    .map_or(bytes.len(), |found| start + found);
                self.at = end;
                return Some(Token::Text(&self.html[start..end]));
            }
            match bytes.get(start + 1) {
                Some(b'!') if bytes[start + 2..].starts_with(b"--") => {
                    // Searched from the dashes, so `<!-->` is a whole comment.
                    self.skip_past(start + 2, "-->");
                }
                Some(b'!' | b'?') => self.skip_past(start + 1, ">"),
                Some(b'/') => match bytes.get(start + 2) {
                    Some(byte) if byte.is_ascii_alphabetic() => {
                        if let Some(token) = self.tag(true) {
                            return Some(token);
                        }
                    }
                    Some(_) => self.skip_past(start + 2, ">"),
                    None => {
                        self.at = bytes.len();
                        return Some(Token::Text(&self.html[start..]));
                    }
                },
                Some(byte) if byte.is_ascii_alphabetic() => {
                    if let Some(token) = self.tag(false) {
                        return Some(token);
                    }
                }
                // A `<` that opens nothing is text.
                _ => {
                    self.at = start + 1;
                    return Some(Token::Text(&self.html[start..start + 1]));
                }
            }
        }
        None
    }
}

/// The attribute that starts at `*at`, which is not white space, `/` or `>`: its name and its
/// value. `None` when a quoted value never ends. Every delimiter is ASCII, so no slice cuts a
/// character.
fn attribute_at<'a>(text: &'a str, at: &mut usize) -> Option<(&'a str, &'a str)> {
    let bytes = text.as_bytes();
    let space = |at: &mut usize| {
        while *at < bytes.len() && bytes[*at].is_ascii_whitespace() {
            *at += 1;
        }
    };
    let start = *at;
    // The first byte belongs to the name, also when it is `=`.
    *at += 1;
    while *at < bytes.len()
        && !bytes[*at].is_ascii_whitespace()
        && !matches!(bytes[*at], b'/' | b'>' | b'=')
    {
        *at += 1;
    }
    let name = text.get(start..*at)?;
    let mut after = *at;
    space(&mut after);
    if bytes.get(after) != Some(&b'=') {
        return Some((name, ""));
    }
    after += 1;
    space(&mut after);
    let value = match bytes.get(after) {
        Some(&quote @ (b'"' | b'\'')) => {
            let open = after + 1;
            let length = bytes[open..].iter().position(|byte| *byte == quote)?;
            *at = open + length + 1;
            &text[open..open + length]
        }
        _ => {
            let open = after;
            while after < bytes.len() && !bytes[after].is_ascii_whitespace() && bytes[after] != b'>'
            {
                after += 1;
            }
            *at = after;
            &text[open..after]
        }
    };
    Some((name, value))
}

/// The value of the first attribute named `name`, as written. An attribute without a value has
/// the empty one.
pub(super) fn attribute<'a>(attributes: &'a str, name: &str) -> Option<&'a str> {
    let bytes = attributes.as_bytes();
    let mut at = 0;
    loop {
        while at < bytes.len() && (bytes[at].is_ascii_whitespace() || bytes[at] == b'/') {
            at += 1;
        }
        if at >= bytes.len() {
            return None;
        }
        let (found, value) = attribute_at(attributes, &mut at)?;
        if found.eq_ignore_ascii_case(name) {
            return Some(value);
        }
    }
}
