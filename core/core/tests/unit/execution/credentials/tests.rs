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
fn a_source_with_no_key_says_how_to_add_one_without_being_certain() {
    let said = words(403, &BTreeMap::new(), true).expect("a source with no key");
    assert!(said.contains("seems to ask for one"), "{said}");
    assert!(said.contains("a 403 can have other reasons"), "{said}");
    // A manifest that sends a credential and reads no secret says nothing.
    assert_eq!(words(403, &BTreeMap::new(), false), None);
}
