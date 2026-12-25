use super::*;

#[test]
fn a_written_message_is_masked_and_on_one_line_also_under_protect() {
    let secrets = RunSecrets::default();
    secrets.hide("sk-live-0123456789");
    secrets.protect();
    let shown = secrets
        .written("Key sk-live-0123456789\treads no smaller window")
        .unwrap();
    assert!(!shown.as_str().contains("sk-live"), "{}", shown.as_str());
    assert!(!shown.as_str().contains('\t'), "{}", shown.as_str());
    assert!(shown.as_str().ends_with("reads no smaller window"));
}
