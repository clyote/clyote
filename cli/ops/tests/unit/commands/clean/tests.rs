use std::path::PathBuf;

use super::cache_question;

/// Only the answers of analysis fields are removed, so the question says so: a person who wants a
/// cached summary or transcript gone is not told that this removes it.
#[test]
fn the_cache_question_names_what_goes_and_what_stays() {
    let question = cache_question(None, &[PathBuf::from("memos.yaml")]);
    assert!(
        question.starts_with(
            "This removes cached answers of analysis fields, stored more than 30 days ago, \
             that none of these pipelines names: memos.yaml."
        ),
        "{question}"
    );
    assert!(
        question.contains("Cached answers of other operations stay."),
        "{question}"
    );
    assert!(question.ends_with("Continue?"), "{question}");
}
