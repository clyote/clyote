//! A text cut into pieces of at most so many characters, for `chunk_text`.
//!
//! A piece ends at the best place in its second half, in this order: before a heading of Markdown,
//! before a paragraph, after a sentence, at the end of a line, before a word. A text without any
//! of them is cut between two characters. The next piece starts up to `overlap` characters before
//! the end of the last one, at a word where there is one. The same input gives the same pieces.
//!
//! The text is read once to find the places; each piece then costs its own length, whatever the
//! size and the overlap are.

#[cfg(test)]
#[path = "../tests/unit/chunk/tests.rs"]
mod tests;

/// The largest `size`, in characters.
pub(crate) const MAX_SIZE: i64 = 100_000;

/// The places a piece can end at, the best first.
const HEADING: usize = 0;
const PARAGRAPH: usize = 1;
const SENTENCE: usize = 2;
const LINE: usize = 3;
const WORD: usize = 4;

/// Where a piece can end, in characters from the start of the text.
#[derive(Clone, Copy)]
struct Place {
    /// Just after the last character of the piece that is not white space.
    end: u32,
    /// The character the text goes on with.
    next: u32,
}

/// What `size` and `overlap` must be. `None` is a value not known yet. The sentence of a refusal
/// holds no value.
pub(crate) fn check(size: Option<i64>, overlap: Option<i64>) -> Result<(), &'static str> {
    if size.is_some_and(|size| !(1..=MAX_SIZE).contains(&size)) {
        return Err("chunk_text: size must be a whole number from 1 to 100000");
    }
    if overlap.is_some_and(|overlap| overlap < 0)
        || size
            .zip(overlap)
            .is_some_and(|(size, overlap)| overlap >= size)
    {
        return Err("chunk_text: overlap must be a whole number from 0 to less than size");
    }
    Ok(())
}

/// Whether a sentence ends with `last`, and whether the next one may follow it with no space.
fn ends_sentence(last: char) -> (bool, bool) {
    match last {
        '。' | '！' | '？' => (true, true),
        '.' | '!' | '?' | '…' => (true, false),
        _ => (false, false),
    }
}

/// Whether a heading of Markdown starts at the start of `text`.
fn starts_heading(text: &str) -> bool {
    let marks = text.bytes().take(7).take_while(|&b| b == b'#').count();
    (1..=6).contains(&marks) && text.as_bytes().get(marks) == Some(&b' ')
}

/// The text, the places in it and the byte where each of its characters starts.
struct Read<'a> {
    text: &'a str,
    starts: Vec<u32>,
    places: [Vec<Place>; 5],
    /// Every character that starts a word after white space, in order.
    words: Vec<u32>,
}

impl<'a> Read<'a> {
    fn new(text: &'a str) -> Self {
        let mut read = Read {
            text,
            starts: Vec::new(),
            places: Default::default(),
            words: Vec::new(),
        };
        // The character that is not white space before this one, the one before it that is no
        // closing quote or bracket, and where the run of white space since then starts.
        let mut end = 0_u32;
        let mut last = ' ';
        let mut newlines = 0_u32;
        let mut spaced = false;
        for (at, (byte, c)) in text.char_indices().enumerate() {
            let at = at as u32;
            read.starts.push(byte as u32);
            if c.is_whitespace() {
                spaced = true;
                newlines += u32::from(c == '\n');
                continue;
            }
            let (sentence, unspaced) = ends_sentence(last);
            if end > 0 && (spaced || (sentence && unspaced)) {
                let class = if newlines > 0 && starts_heading(&text[byte..]) {
                    HEADING
                } else if newlines > 1 {
                    PARAGRAPH
                } else if sentence {
                    SENTENCE
                } else if newlines > 0 {
                    LINE
                } else {
                    WORD
                };
                read.places[class].push(Place { end, next: at });
                if spaced {
                    read.words.push(at);
                }
            }
            if !matches!(
                c,
                '"' | '\'' | ')' | ']' | '”' | '’' | '»' | '」' | '』' | '）'
            ) {
                last = c;
            }
            end = at + 1;
            newlines = 0;
            spaced = false;
        }
        read
    }

    fn length(&self) -> usize {
        self.starts.len()
    }

    /// The characters from `from` to before `to`.
    fn slice(&self, from: usize, to: usize) -> &'a str {
        let byte = |at: usize| {
            self.starts
                .get(at)
                .map_or(self.text.len(), |&byte| byte as usize)
        };
        &self.text[byte(from)..byte(to)]
    }

    /// The best place that leaves a piece from `start` of more than `least` and at most `most`
    /// characters.
    fn place(&self, start: usize, least: usize, most: usize) -> Option<Place> {
        self.places.iter().find_map(|places| {
            let fit = places.partition_point(|place| place.end as usize <= start + most);
            let place = places[..fit].last().copied()?;
            (place.end as usize > start + least).then_some(place)
        })
    }

    /// The first word that starts at `from` or after it.
    fn word_from(&self, from: usize) -> Option<usize> {
        let at = self.words.partition_point(|&word| (word as usize) < from);
        self.words.get(at).map(|&word| word as usize)
    }

    /// `at`, or, where it is white space, the word after it.
    fn skip_space(&self, at: usize) -> usize {
        if self.slice(at, at + 1).chars().all(char::is_whitespace) {
            self.word_from(at).unwrap_or(self.length())
        } else {
            at
        }
    }
}

/// Hands each piece of `text` to `emit` in order, until it answers `false`. `size` and `overlap`
/// are what [`check`] accepts.
pub(crate) fn chunks(text: &str, size: usize, overlap: usize, mut emit: impl FnMut(&str) -> bool) {
    // A text of more than 4 GiB cannot be in an Arrow string column.
    if u32::try_from(text.len()).is_err() {
        return;
    }
    let read = Read::new(text.trim());
    let (size, overlap) = (size.max(1), overlap.min(size.saturating_sub(1)));
    // No piece ends in the first half of its window, nor inside what the next one repeats: the
    // next piece always starts further on.
    let least = (size / 2).max(overlap);
    let mut start = 0;
    while start < read.length() {
        if read.length() - start <= size {
            emit(read.slice(start, read.length()));
            return;
        }
        let (end, next) = match read.place(start, least, size) {
            Some(place) => (place.end as usize, place.next as usize),
            None => (start + size, start + size),
        };
        let piece = read.slice(start, end).trim_end();
        if !piece.is_empty() && !emit(piece) {
            return;
        }
        let end = start + piece.chars().count();
        let repeated = end.saturating_sub(overlap);
        start = if overlap > 0 && repeated > start {
            let word = read.word_from(repeated).filter(|&word| word < end);
            read.skip_space(word.unwrap_or(repeated))
        } else {
            read.skip_space(next)
        };
    }
}
