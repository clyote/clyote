use super::*;

#[test]
fn an_import_ends_by_naming_the_next_command_for_where_the_draft_went() {
    let beside = next_step(Some(Path::new("manifests/orders/manifest.yaml")), "orders");
    assert!(
        beside.contains("pipeline create --pipeline orders --source orders --interactive"),
        "{beside}"
    );
    assert!(!beside.contains("save the draft"), "{beside}");

    let elsewhere = next_step(
        Some(Path::new("shop/manifests/orders/manifest.yaml")),
        "orders",
    );
    assert!(elsewhere.contains("--dir shop "), "{elsewhere}");

    for out in [None, Some(Path::new("draft.yaml"))] {
        let line = next_step(out, "orders");
        assert!(
            line.contains("save the draft as manifests/orders/manifest.yaml"),
            "{line}"
        );
        assert!(line.contains("detect-pagination"), "{line}");
    }
}
