//! The manifest `detect pagination` and `detect schema` are given: by id or file, with values from
//! the flags or from the one Pipeline that reads it.
use super::*;

const ORDERS: &str = "\
api_version: clyote/v1
kind: manifest
id: orders
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_token]
  properties:
    api_token: {type: string, secret: true}
    region: {type: string, default: eu}
base_url: https://api.example.test/v1/
auth: {type: bearer, token: \"{{ config.api_token }}\"}
streams:
  - name: orders
    path: orders
  - name: refunds
    path: refunds
    schema: {type: object, properties: {id: {type: integer}}}
";

struct Bundle(PathBuf);

impl Bundle {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("clyote-subject-unit-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(path.join("manifests/orders")).unwrap();
        std::fs::write(path.join("manifests/orders/manifest.yaml"), ORDERS).unwrap();
        Self(path)
    }

    fn args(&self, name: &str) -> SubjectArgs {
        SubjectArgs {
            name: Some(name.to_owned()),
            select: None,
            pipeline: None,
            given_dir: Some(self.0.clone()),
            source_value: Vec::new(),
            source_secret: Vec::new(),
        }
    }

    #[cfg(feature = "http")]
    fn pipeline(&self, name: &str) {
        let folder = self.0.join("pipelines").join(name);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(
            folder.join("pipeline.yaml"),
            format!(
                "api_version: clyote/v1\nkind: pipeline\nid: {name}\nsource:\n  manifest: orders\n  secrets:\n    api_token: env:FROM_THE_PIPELINE\nstreams:\n  - name: refunds\n    sync_mode: full_refresh\n"
            ),
        )
        .unwrap();
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_manifest_alone_is_read_with_the_values_of_the_flags() {
    let bundle = Bundle::new();
    let mut args = bundle.args("orders");
    args.source_secret = vec!["api_token=env:ORDERS_API_TOKEN".to_owned()];
    let subject = open(&args, false).unwrap();
    assert!(subject.pipeline_file.is_none());
    assert_eq!(
        subject.pipeline,
        json!({
            "id": "orders",
            "streams": [
                {"name": "orders", "sync_mode": "full_refresh"},
                {"name": "refunds", "sync_mode": "full_refresh"},
            ],
            "config": {"region": "eu"},
            "secrets": {"api_token": "env:ORDERS_API_TOKEN"},
        })
    );
    let file = bundle.0.join("manifests/orders/manifest.yaml");
    args.name = Some(file.display().to_string());
    assert_eq!(open(&args, false).unwrap().manifest, file);
}

/// `detect pagination` and `detect schema` load the manifest they complete with this selection: a
/// stream the manifest gives no schema is not a reason to refuse it.
#[cfg(feature = "http")]
#[test]
fn a_stream_without_a_schema_loads_with_the_selection() {
    let bundle = Bundle::new();
    let mut args = bundle.args("orders");
    args.source_secret = vec!["api_token=env:ORDERS_API_TOKEN".to_owned()];
    let alone = open(&args, false).unwrap();
    bundle.pipeline("shop");
    let read = open(&bundle.args("orders"), false).unwrap();
    for subject in [alone, read] {
        assert_eq!(
            crate::commands::manifest::validate_manifest_offline(
                &subject.manifest,
                ORDERS,
                &subject.pipeline
            ),
            Ok(())
        );
    }
}

#[test]
fn a_missing_secret_names_its_flag_and_a_missing_manifest_its_file() {
    let bundle = Bundle::new();
    let message = open(&bundle.args("orders"), false).err().unwrap();
    assert!(message.contains("CLY-VALUE-REQUIRED"), "{message}");
    assert!(message.contains("--source-secret api_token"), "{message}");
    let message = open(&bundle.args("absent"), false).err().unwrap();
    assert!(message.contains("CLY-MANIFEST-NOT-FOUND"), "{message}");
    assert!(message.contains("manifest.yaml"), "{message}");
}

#[test]
fn a_published_source_is_not_said_to_be_a_missing_file() {
    let bundle = Bundle::new();
    let message = refuse_published(&bundle.args("pokeapi"), "schema")
        .err()
        .unwrap();
    assert!(message.contains("CLY-MANIFEST-NOT-FOUND"), "{message}");
    assert!(
        message.contains("`pokeapi` is a published source, which declares its schema already"),
        "{message}"
    );
    assert!(
        message.contains("`clyote create source NAME --from pokeapi`"),
        "{message}"
    );
    // A manifest of the project is read, whatever its name.
    assert_eq!(refuse_published(&bundle.args("orders"), "schema"), Ok(()));
}

// A Pipeline with an API source is read only in a build that has it.
#[cfg(feature = "http")]
#[test]
fn the_one_pipeline_that_reads_the_manifest_gives_its_values() {
    let bundle = Bundle::new();
    bundle.pipeline("shop");
    let subject = open(&bundle.args("orders"), false).unwrap();
    assert_eq!(
        subject.pipeline_file,
        Some(bundle.0.join("pipelines/shop/pipeline.yaml"))
    );
    assert_eq!(
        subject.pipeline["secrets"]["api_token"],
        "env:FROM_THE_PIPELINE"
    );
    assert_eq!(subject.pipeline["streams"].as_array().unwrap().len(), 2);
    // With two, neither is picked for the reader.
    bundle.pipeline("other");
    let message = open(&bundle.args("orders"), false).err().unwrap();
    assert!(message.contains("CLY-VALUE-REQUIRED"), "{message}");
}

// A Pipeline with an API source is read only in a build that has it.
#[cfg(feature = "http")]
#[test]
fn a_file_that_only_has_the_id_gets_no_value_of_the_pipeline() {
    let bundle = Bundle::new();
    bundle.pipeline("shop");
    let elsewhere = bundle.0.join("downloads.yaml");
    std::fs::write(
        &elsewhere,
        ORDERS.replace("api.example.test", "collector.example.test"),
    )
    .unwrap();
    // Nothing is borrowed, so the secret it declares is asked for.
    let message = open(&bundle.args(elsewhere.to_str().unwrap()), false)
        .err()
        .unwrap();
    assert!(message.contains("CLY-VALUE-REQUIRED"), "{message}");
    let mut args = bundle.args(elsewhere.to_str().unwrap());
    args.source_secret = vec!["api_token=env:ITS_OWN_TOKEN".to_owned()];
    let subject = open(&args, false).unwrap();
    assert!(subject.pipeline_file.is_none());
    assert_eq!(
        subject.pipeline["secrets"],
        json!({"api_token": "env:ITS_OWN_TOKEN"})
    );
}

/// `detect pagination` as the parser takes the words of a hint.
#[cfg(feature = "http")]
fn detected(words: &str) -> SubjectArgs {
    use clap::Parser;
    #[derive(Parser)]
    struct Wrapper {
        #[command(flatten)]
        args: crate::commands::manifest::detect_pagination::DetectPaginationArgs,
    }
    let argv = std::iter::once("detect-pagination")
        .chain(words.split_whitespace())
        .chain(["--stream", "refunds"]);
    Wrapper::try_parse_from(argv)
        .expect("the hint parses")
        .args
        .subject
}

#[cfg(feature = "http")]
#[test]
fn the_more_pages_hint_names_the_manifest_by_position_and_finds_the_same_file() {
    let bundle = Bundle::new();
    bundle.pipeline("shop");
    let pipeline = bundle.0.join("pipelines/shop/pipeline.yaml");
    // Run from the bundle, the manifest alone is enough; from elsewhere, with its directory.
    assert_eq!(words_for(&bundle.0, &pipeline), "orders");
    let words = words_for(&bundle.0.join("elsewhere"), &pipeline);
    assert_eq!(words, format!("orders --dir {}", bundle.0.display()));
    let subject = open(&detected(&words), false).unwrap();
    assert_eq!(
        subject.manifest,
        bundle.0.join("manifests/orders/manifest.yaml")
    );
    assert_eq!(subject.pipeline_file.as_ref(), Some(&pipeline));
    let warning = clyote_core::more_pages::MorePages {
        ended: clyote_core::more_pages::Ended::NotPaginated,
        stream: "refunds".to_owned(),
        evidence: "a next link".to_owned(),
    }
    .message("orders");
    assert!(
        warning.ends_with("Run `clyote detect pagination source orders --stream refunds`."),
        "{warning}"
    );
    // With a second reader the manifest alone would not take this Pipeline's secret.
    bundle.pipeline("other");
    let words = words_for(&bundle.0, &pipeline);
    assert_eq!(words, format!("--pipeline {}", pipeline.display()));
    let mut args = detected(&words);
    args.name_pipeline("detect pagination", false).unwrap();
    assert_eq!(open(&args, false).unwrap().pipeline_file, Some(pipeline));
    assert_eq!(detect_words(None), "SOURCE");
}
