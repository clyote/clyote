use super::*;

#[test]
fn a_written_manifest_ends_by_naming_the_next_command_for_where_it_went() {
    let home = next_step(Path::new("manifests/orders/manifest.yaml"), "orders");
    assert!(
        home.starts_with("Wrote manifests/orders/manifest.yaml."),
        "{home}"
    );
    assert!(
        home.contains("create pipeline orders --source orders`"),
        "{home}"
    );
    assert!(home.contains("detect pagination source orders`"), "{home}");
    assert!(!home.contains("copy it to"), "{home}");

    let bundle = next_step(Path::new("shop/manifests/orders/manifest.yaml"), "orders");
    assert!(bundle.contains("--source orders --dir shop`"), "{bundle}");
    assert!(
        bundle.contains("detect pagination source orders --dir shop`"),
        "{bundle}"
    );

    let elsewhere = next_step(Path::new("draft.yaml"), "orders");
    assert!(
        elsewhere.contains("copy it to manifests/orders/manifest.yaml of a project"),
        "{elsewhere}"
    );
}
