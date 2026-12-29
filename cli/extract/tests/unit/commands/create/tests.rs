use super::*;

/// What the MCP guard takes for a document is read as one, with no file looked for: a name stays
/// a manifest to copy.
#[test]
fn from_with_a_path_or_an_address_is_a_document_whether_or_not_the_file_is_there() {
    let read = |value: &str| {
        let mut args: Vec<OsString> = ["clyote", "create", "source", "x", "--from", value]
            .iter()
            .map(OsString::from)
            .collect();
        document_after_from(&mut args);
        args[4].to_str().unwrap().to_owned()
    };
    for document in [
        "../other/openapi-spec",
        "/nowhere/spec.YAML",
        "specs/openapi",
        "specs\\shop",
        "spec.Json",
        "https://example.com/openapi",
    ] {
        assert_eq!(read(document), "--from-openapi", "{document}");
    }
    for manifest in ["pokeapi", "openapi", "official:pokeapi@0.1.0"] {
        assert_eq!(read(manifest), "--from", "{manifest}");
    }
}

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
