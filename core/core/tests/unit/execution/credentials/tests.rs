use super::*;

#[test]
fn the_note_names_each_secret_and_its_reference() {
    let references = BTreeMap::from([
        (
            "api_key".to_owned(),
            SecretRef::from_backend("env:SHOP_KEY".to_owned()),
        ),
        (
            "user".to_owned(),
            SecretRef::from_backend("env:SHOP_USER".to_owned()),
        ),
    ]);
    assert_eq!(
        words(401, &references, false).as_deref(),
        Some("Secrets the source used: `api_key` (env:SHOP_KEY), `user` (env:SHOP_USER).")
    );
}

#[test]
fn a_403_to_a_key_says_which_stream_it_may_not_read() {
    let references = BTreeMap::from([(
        "api_key".to_owned(),
        SecretRef::from_backend("env:SHOP_KEY".to_owned()),
    )]);
    assert_eq!(
        note_of(403, &references, false, Some("charges")).as_deref(),
        Some(
            "The key is accepted but may not read `charges`: give it that right, or remove the \
             stream.\nSecrets the source used: `api_key` (env:SHOP_KEY)."
        )
    );
    let refused_key = note_of(401, &references, false, Some("charges")).unwrap();
    assert!(!refused_key.contains("charges"), "{refused_key}");
}

#[test]
fn a_source_with_no_key_says_how_to_add_one_without_being_certain() {
    let said = words(403, &BTreeMap::new(), true).expect("a source with no key");
    assert!(said.contains("seems to ask for one"), "{said}");
    assert!(said.contains("a 403 can have other reasons"), "{said}");
    // A manifest that sends a credential and reads no secret says nothing.
    assert_eq!(words(403, &BTreeMap::new(), false), None);
}

#[test]
fn a_key_that_no_header_can_carry_is_named_by_its_secret() {
    let references = BTreeMap::from([
        (
            "api_key".to_owned(),
            SecretRef::from_backend("env:SHOP_KEY".to_owned()),
        ),
        (
            "user".to_owned(),
            SecretRef::from_backend("env:SHOP_USER".to_owned()),
        ),
    ]);
    for broken in [
        "made-up-chavé",
        "made-up-🔑",
        "made-up-’quoted’",
        "made-up\n",
    ] {
        let mut config = Map::new();
        config.insert("api_key".to_owned(), Value::from(broken));
        config.insert("user".to_owned(), Value::from("made-up user\t1"));
        let line = unsendable_words(&references, &config).expect("one secret is named");
        assert!(line.contains("`api_key` (env:SHOP_KEY)"), "{line}");
        assert!(!line.contains("SHOP_USER"), "{line}");
        assert!(!line.contains("made-up"), "{line}");
    }
    let mut config = Map::new();
    config.insert("api_key".to_owned(), Value::from("made-up-key-~!"));
    assert_eq!(unsendable_words(&references, &config), None);
}

#[test]
fn a_used_up_limit_says_the_time_of_the_next_try_when_the_source_gives_it() {
    let at = |text: &str| {
        chrono::DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&chrono::Utc)
    };
    let now = at("2026-12-27T06:00:00Z");
    assert_eq!(
        limit_words(
            Some(at("2026-12-27T06:45:30Z")),
            now,
            Some("`auth_mode: token`")
        ),
        "The limit of requests is used up until 06:46 UTC. Run again then, or sign in: \
         `auth_mode: token`."
    );
    assert_eq!(
        limit_words(Some(at("2026-12-28T00:00:00Z")), now, None),
        "The limit of requests is used up until 2026-12-28 00:00 UTC. Run again then."
    );
    assert_eq!(
        limit_words(None, now, None),
        "The limit of requests is used up. Run again later."
    );
}
