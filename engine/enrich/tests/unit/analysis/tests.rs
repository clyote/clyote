use super::*;

/// The key of an entry is what finds an answer that was paid: without `metadata` it must not move.
#[test]
fn the_key_of_an_input_without_metadata_is_the_digest_of_its_text_or_audio() {
    assert_eq!(
        input_key(None, Some("call me back"), None).unwrap(),
        "text:8c87e34b50c1685a7150662b0de816d56467854b33f635a247e1867984e56561"
    );
    assert_eq!(input_key(Some("0a1b"), None, None).unwrap(), "audio:0a1b");
    assert_eq!(input_key(None, None, Some("Customer: Ann")), None);
}
