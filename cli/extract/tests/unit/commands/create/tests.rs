use super::*;

/// `--from` reads what `--source` reads: the project's manifest first, then a published one.
#[test]
fn from_takes_a_manifest_of_the_project_first_then_a_published_one() {
    let held = |id: &str| (id == "github").then(|| "manifests/github/manifest.yaml".to_owned());
    let published = |asked: &str| CopyOf::Published(asked.to_owned());
    assert_eq!(
        named_by_from("github", held),
        CopyOf::Project("manifests/github/manifest.yaml".to_owned())
    );
    assert_eq!(named_by_from("official:github", held), published("github"));
    assert_eq!(
        named_by_from("github@1.2.3", held),
        published("github@1.2.3")
    );
    assert_eq!(
        named_by_from("official:github@1.2.3", held),
        published("github@1.2.3")
    );
    assert_eq!(named_by_from("stripe", held), published("stripe"));
    for invalid in ["Items!", "official:", "official:Items!", "stripe@one"] {
        assert_eq!(named_by_from(invalid, held), CopyOf::Invalid, "{invalid}");
    }
}
