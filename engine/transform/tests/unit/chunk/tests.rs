//! `chunk_text`: where the pieces end, and that they cover the text.

use proptest::prelude::*;

use super::{check, chunks};

fn pieces(text: &str, size: usize, overlap: usize) -> Vec<&str> {
    let mut found = Vec::new();
    // The pieces are slices of `text`; the closure cannot say so, so they are found again.
    chunks(text, size, overlap, |piece| {
        found.push((
            piece.as_ptr() as usize - text.as_ptr() as usize,
            piece.len(),
        ));
        true
    });
    found
        .into_iter()
        .map(|(at, length)| &text[at..at + length])
        .collect()
}

#[test]
fn a_short_text_is_one_piece_and_an_empty_one_none() {
    assert_eq!(pieces("  short text \n", 100, 10), ["short text"]);
    assert!(pieces("", 10, 0).is_empty());
    assert!(pieces(" \n\t ", 10, 0).is_empty());
}

#[test]
fn a_piece_ends_at_the_best_place_in_its_second_half() {
    assert_eq!(
        pieces("# One\n\nAlpha beta gamma.\n\n# Two\n\nDelta.", 30, 0),
        ["# One\n\nAlpha beta gamma.", "# Two\n\nDelta."]
    );
    assert_eq!(
        pieces("One two. Three four five six", 14, 0),
        ["One two.", "Three four", "five six"]
    );
    assert_eq!(
        pieces("- alpha one\n- beta two\n- gamma", 16, 0),
        ["- alpha one", "- beta two", "- gamma"]
    );
    assert_eq!(pieces("甲乙丙。丁戊己。", 5, 0), ["甲乙丙。", "丁戊己。"]);
}

#[test]
fn an_overlap_starts_at_a_word() {
    assert_eq!(
        pieces("One two. Three four five six", 14, 6),
        ["One two.", "two. Three", "Three four", "four five six"]
    );
}

#[test]
fn a_text_with_no_place_is_cut_between_characters() {
    assert_eq!(pieces("abcdefghij", 4, 1), ["abcd", "defg", "ghij"]);
    assert_eq!(pieces("áéíóú", 2, 0), ["áé", "íó", "ú"]);
}

#[test]
fn numbers_out_of_range_are_refused() {
    for (size, overlap) in [(0, 0), (-1, 0), (100_001, 0), (10, 10), (10, -1)] {
        assert!(
            check(Some(size), Some(overlap)).is_err(),
            "{size} {overlap}"
        );
    }
    for (size, overlap) in [(1, 0), (100_000, 99_999), (10, 9)] {
        assert!(check(Some(size), Some(overlap)).is_ok(), "{size} {overlap}");
    }
    assert!(check(None, Some(5)).is_ok());
    assert!(check(Some(0), None).is_err());
}

/// The caller stops the pieces; a size that repeats the text must not make the work grow before
/// it can.
#[test]
fn the_caller_can_stop_the_pieces() {
    let text = "a ".repeat(500_000);
    let mut count = 0;
    chunks(&text, 100_000, 99_999, |_| {
        count += 1;
        count < 10
    });
    assert_eq!(count, 10);
}

fn part() -> impl Strategy<Value = String> {
    const PARTS: &[&str] = &[
        "a", "word", " ", "  ", "\n", "\n\n", "\r\n", ". ", "? ", "。", "# ", "## ", "é", "漢",
        "🙂", "\"", ")", "\u{a0}",
    ];
    prop_oneof![
        5 => proptest::sample::select(PARTS).prop_map(str::to_owned),
        1 => any::<char>().prop_map(String::from),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn the_pieces_cover_the_text(
        parts in proptest::collection::vec(part(), 0..200),
        size in 1_usize..80,
        overlap in 0_usize..80,
    ) {
        let text = parts.concat();
        let overlap = overlap % size;
        let found = pieces(&text, size, overlap);
        let mut covered = vec![false; text.len()];
        let mut before = None;
        for piece in &found {
            let at = piece.as_ptr() as usize - text.as_ptr() as usize;
            prop_assert!(!piece.is_empty() && piece.chars().count() <= size);
            prop_assert!(before.is_none_or(|before| at > before));
            before = Some(at);
            covered[at..at + piece.len()].fill(true);
        }
        for (at, c) in text.char_indices() {
            prop_assert!(c.is_whitespace() || covered[at], "{c:?} at {at} of {text:?}: {found:?}");
        }
        prop_assert_eq!(pieces(&text, size, overlap), found);
    }
}
