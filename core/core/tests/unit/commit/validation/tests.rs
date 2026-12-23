use super::{
    find_stream_key, labelled_by_stream, stream_key, stream_key_of_label, stream_label,
    valid_digest, valid_stream_key,
};
use std::collections::BTreeMap;

#[test]
fn valid_digest_accepts_upper_and_lower_hex_but_not_63_or_65_chars() {
    let mixed = "0123456789abcdefABCDEF0123456789abcdefABCDEF0123456789abcdefABCD";
    assert_eq!(mixed.len(), 64);
    assert!(valid_digest(mixed));
    assert!(valid_digest(&"a".repeat(64)));
    assert!(valid_digest(&"A".repeat(64)));
    assert!(!valid_digest(&"a".repeat(63)));
    assert!(!valid_digest(&"a".repeat(65)));
    assert!(!valid_digest(&"g".repeat(64)));
}

#[test]
fn stream_key_is_the_json_tuple_of_namespace_and_name() {
    assert_eq!(stream_key(None, "orders"), r#"[null,"orders"]"#);
    assert_eq!(stream_key(Some("shop"), "orders"), r#"["shop","orders"]"#);
    // The encoding escapes what a name may hold, so two streams never share a key.
    assert_eq!(stream_key(None, "a\"b"), r#"[null,"a\"b"]"#);
    assert!(valid_stream_key(&stream_key(Some("shop"), "orders")));
}

#[test]
fn a_bare_name_names_the_only_stream_that_has_it() {
    let crm = stream_key(Some("crm"), "orders");
    let shop = stream_key(Some("shop"), "orders");
    let users = stream_key(Some("shop"), "users");
    let bare = stream_key(None, "items");
    let keys = [&crm, &shop, &users, &bare].map(String::as_str);
    let find = |label: &str| find_stream_key(label, keys);
    assert_eq!(find("users"), Ok(Some(users.clone())));
    assert_eq!(find("shop/orders"), Ok(Some(shop.clone())));
    assert_eq!(find("items"), Ok(Some(bare.clone())));
    assert_eq!(find("absent"), Ok(None));
    assert_eq!(find("crm/users"), Ok(None));
    assert_eq!(
        find("orders"),
        Err(vec!["crm/orders".to_owned(), "shop/orders".to_owned()])
    );
    // A stream without a namespace is the one its name names, whatever else is called so.
    let namespaced = stream_key(Some("crm"), "items");
    assert_eq!(
        find_stream_key("items", [namespaced.as_str(), bare.as_str()]),
        Ok(Some(bare.clone()))
    );
}

#[test]
fn a_stream_label_is_the_name_or_the_namespace_and_the_name() {
    for (namespace, name, label) in [
        (None, "orders", "orders"),
        (Some("crm"), "orders", "crm/orders"),
    ] {
        let key = stream_key(namespace, name);
        assert_eq!(stream_label(&key), label);
        assert_eq!(stream_key_of_label(label), key);
    }
    // A key that is not the tuple is shown as it is.
    assert_eq!(stream_label("not-a-tuple"), "not-a-tuple");
    let counts = BTreeMap::from([(stream_key(None, "orders"), 3)]);
    assert_eq!(
        labelled_by_stream(&counts),
        BTreeMap::from([("orders".to_owned(), 3)])
    );
}
