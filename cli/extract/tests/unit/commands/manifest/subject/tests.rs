//! The manifest `detect pagination` and `infer schema` are given: by id or file, with values from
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
            pipeline: None,
            dir: self.0.clone(),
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
    let subject = open(&args).unwrap();
    assert!(subject.pipeline_file.is_none());
    assert_eq!(
        subject.pipeline,
        json!({
            "id": "orders",
            "streams": [
                {"name": "orders", "sync_mode": "full_refresh", "schema": {"type": "object"}},
                {"name": "refunds", "sync_mode": "full_refresh"},
            ],
            "config": {"region": "eu"},
            "secrets": {"api_token": "env:ORDERS_API_TOKEN"},
        })
    );
    let file = bundle.0.join("manifests/orders/manifest.yaml");
    args.name = Some(file.display().to_string());
    assert_eq!(open(&args).unwrap().manifest, file);
}

#[test]
fn a_missing_secret_names_its_flag_and_a_missing_manifest_its_file() {
    let bundle = Bundle::new();
    let message = open(&bundle.args("orders")).err().unwrap();
    assert!(message.contains("CLY-VALUE-REQUIRED"), "{message}");
    assert!(message.contains("--source-secret api_token"), "{message}");
    let message = open(&bundle.args("absent")).err().unwrap();
    assert!(message.contains("CLY-MANIFEST-NOT-FOUND"), "{message}");
    assert!(message.contains("manifest.yaml"), "{message}");
}

// A Pipeline with an API source is read only in a build that has it.
#[cfg(feature = "http")]
#[test]
fn the_one_pipeline_that_reads_the_manifest_gives_its_values() {
    let bundle = Bundle::new();
    bundle.pipeline("shop");
    let subject = open(&bundle.args("orders")).unwrap();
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
    let message = open(&bundle.args("orders")).err().unwrap();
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
    let message = open(&bundle.args(elsewhere.to_str().unwrap()))
        .err()
        .unwrap();
    assert!(message.contains("CLY-VALUE-REQUIRED"), "{message}");
    let mut args = bundle.args(elsewhere.to_str().unwrap());
    args.source_secret = vec!["api_token=env:ITS_OWN_TOKEN".to_owned()];
    let subject = open(&args).unwrap();
    assert!(subject.pipeline_file.is_none());
    assert_eq!(
        subject.pipeline["secrets"],
        json!({"api_token": "env:ITS_OWN_TOKEN"})
    );
}
