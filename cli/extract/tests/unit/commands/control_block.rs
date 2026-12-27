//! Which destinations take a `control` block, what `validate` refuses, and which control bucket a
//! run is given.
#![allow(dead_code, unused_imports)]
use super::*;
use crate::tests::FixtureDir;

/// Load a `pokeapi` Pipeline whose destination manifest is `manifest` with the `config` and
/// `secrets` lines given, and whose output block holds `output`.
#[cfg(all(feature = "http", feature = "gcs"))]
fn load(
    manifest: &str,
    config: &str,
    secrets: &str,
    output: &str,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    crate::register_destinations().unwrap();
    let fixture = FixtureDir::new();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    fixture.write(
        "manifests/pokeapi/manifest.yaml",
        &std::fs::read_to_string(
            repo.join("core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"),
        )
        .unwrap(),
    );
    let pipeline = fixture.write(
        "pipelines/pipeline.yaml",
        &format!(
            "api_version: clyote/v1\nkind: pipeline\nid: pokeapi-control\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n  manifest: {manifest}\n  config:\n{config}{secrets}streams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n{output}"
        ),
    );
    load_pipeline(Some(&pipeline))
}

#[cfg(all(feature = "http", feature = "gcs"))]
fn codes(
    loaded: Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure>,
) -> Vec<&'static str> {
    loaded
        .err()
        .expect("the Pipeline is refused")
        .0
        .into_iter()
        .map(|diagnostic| diagnostic.code)
        .collect()
}

#[cfg(all(feature = "http", feature = "gcs"))]
const OBJECTS: &str = "  prefix: pokeapi\n  write_mode: overwrite\n";

#[cfg(all(feature = "http", feature = "gcs"))]
fn gcs(control: &str) -> String {
    format!("    bucket: data-bucket\n    format: parquet\n{control}")
}

#[cfg(all(feature = "http", feature = "gcs", feature = "localfs"))]
#[test]
fn a_cloud_destination_refuses_control_records_on_this_machine() {
    let refused = codes(load(
        "gcs",
        &gcs("    control:\n      type: local\n      path: records\n"),
        "",
        OBJECTS,
    ));
    assert!(
        refused.contains(&"CLY-CONTROL-LOCATION-INVALID"),
        "{refused:?}"
    );
}

#[cfg(all(feature = "http", feature = "gcs"))]
#[test]
fn a_bucket_destination_keeps_its_own_control_bucket_and_takes_another() {
    let loaded = load(
        "gcs",
        &gcs("    control:\n      type: gcs\n      bucket: records-bucket\n"),
        "",
        OBJECTS,
    )
    .expect("a gcs control block is valid");
    // The bucket type has no configured control bucket, so the variable has no part in it.
    assert_eq!(
        pipeline_control_bucket(&loaded, Some("another-bucket".to_owned())),
        Ok(None)
    );
}

#[cfg(all(feature = "http", feature = "gcs", feature = "postgres-destination"))]
#[test]
fn a_sql_destination_refuses_the_control_block() {
    let refused = codes(load(
        "postgres",
        "    host: db.example.com\n    database: analytics\n    username: loader\n    control:\n      type: gcs\n      bucket: records-bucket\n",
        "  secrets:\n    password_secret: env:CONTROL_TEST_PASSWORD\n",
        "  write_mode: overwrite\n",
    ));
    assert!(
        refused.contains(&"CLY-CONTROL-DESTINATION-UNSUPPORTED"),
        "{refused:?}"
    );
}

#[cfg(all(feature = "http", feature = "gcs", feature = "bigquery"))]
fn bigquery(
    extra: &str,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    load(
        "bigquery",
        &format!("    project: demo-project\n    dataset: analytics\n    location: US\n{extra}"),
        "",
        "  table_prefix: clyote\n  write_mode: append\n  schema: {type: object}\n",
    )
}

#[cfg(all(feature = "http", feature = "gcs", feature = "bigquery"))]
#[test]
fn a_warehouse_refuses_a_control_block_and_a_configured_bucket_that_disagree() {
    let loaded = bigquery("    control:\n      type: gcs\n      bucket: records-bucket\n")
        .expect("a gcs control block is valid");
    for configured in [None, Some("records-bucket".to_owned()), Some(String::new())] {
        assert_eq!(
            pipeline_control_bucket(&loaded, configured),
            Ok(Some("records-bucket".to_owned()))
        );
    }
    assert_eq!(
        pipeline_control_bucket(&loaded, Some("another-bucket".to_owned())),
        Err(clyote_core::destinations::CONTROL_CONFLICT)
    );
}

#[cfg(all(
    feature = "http",
    feature = "gcs",
    feature = "bigquery",
    feature = "s3"
))]
#[test]
fn a_load_job_needs_its_control_records_in_a_gcs_bucket() {
    let refused = codes(bigquery(
        "    staging_method: load_job\n    control:\n      type: s3\n      bucket: records-bucket\n      region: us-east-1\n",
    ));
    assert!(
        refused.contains(&"CLY-CONTROL-LOCATION-INVALID"),
        "{refused:?}"
    );
}

#[test]
fn the_control_of_settings_yaml_is_the_default_of_the_types_that_record_the_place() {
    crate::register_destinations().unwrap();
    for id in clyote_core::destinations::catalog_ids() {
        let entry = clyote_core::destinations::catalog_entry(id).unwrap();
        let Some(registration) = clyote_core::destinations::registered(&entry.connector) else {
            continue;
        };
        let contract = &registration.contract;
        assert_eq!(
            clyote_core::settings::control_applies_to(&entry.connector),
            contract.takes_control_block()
                && contract.supports_control_store()
                && contract.configured_control_bucket_type().is_none(),
            "{id}"
        );
    }
}

#[cfg(all(feature = "http", feature = "gcs", feature = "localfs"))]
#[test]
fn the_control_of_settings_yaml_reaches_a_loaded_pipeline_that_names_none() {
    crate::register_destinations().unwrap();
    let fixture = FixtureDir::new();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    fixture.write(
        "manifests/pokeapi/manifest.yaml",
        &std::fs::read_to_string(
            repo.join("core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"),
        )
        .unwrap(),
    );
    let pipeline = fixture.write(
        "pipelines/pipeline.yaml",
        "api_version: clyote/v1\nkind: pipeline\nid: pokeapi-control\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: gcs\n  config:\n    bucket: data-bucket\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  prefix: pokeapi\n  write_mode: overwrite\n",
    );
    let place = |loaded: &clyote_core::ValidatedConfiguration| {
        clyote_core::destinations::declared_place("gcs", &loaded.destination_bytes)
            .map(|location| location.describe())
    };
    assert_eq!(place(&load_pipeline(Some(&pipeline)).unwrap()), None);
    fixture.write(
        "settings.yaml",
        "api_version: clyote/v1\nkind: settings\ncontrol:\n  type: gcs\n  bucket: records-bucket\n",
    );
    let described = place(&load_pipeline(Some(&pipeline)).unwrap()).expect("the default applies");
    assert!(described.contains("records-bucket"), "{described}");
    // A file that is wrong stops the Pipeline: it never runs as if the file were not there.
    fixture.write(
        "settings.yaml",
        "api_version: clyote/v1\nkind: settings\ncontrols: 1\n",
    );
    assert!(load_pipeline(Some(&pipeline)).is_err());
    fixture.write(
        "settings.yaml",
        "api_version: clyote/v1\nkind: settings\ncontrol:\n  type: local\n  path: records\n",
    );
    let refused = codes(load_pipeline(Some(&pipeline)));
    assert_eq!(refused, ["CLY-CONTROL-LOCATION-INVALID"]);
}

#[cfg(all(feature = "http", feature = "gcs", feature = "bigquery"))]
#[test]
fn a_warehouse_with_no_place_for_its_control_records_says_so() {
    use clyote_core::destinations::{CONTROL_PLACE_REQUIRED, ControlOpenError, ControlRequest};
    let loaded = bigquery("").expect("a control block is not required to load");
    for configured in [None, Some(String::new())] {
        assert_eq!(
            pipeline_control_bucket(&loaded, configured.clone()),
            Err(CONTROL_PLACE_REQUIRED)
        );
        // What `status`, `reset state`, `ops history` and `repair` open the records through.
        let mut secrets = clyote_runtime::composition::LazySecrets::default();
        let opened = clyote_core::destinations::open_control(ControlRequest {
            loaded: &loaded,
            secrets: &mut secrets,
            configured_bucket: configured,
            access: clyote_core::destinations::ControlAccess::ReadOnly,
        });
        assert!(matches!(
            opened,
            Err(ControlOpenError::Invalid(CONTROL_PLACE_REQUIRED))
        ));
    }
    // A value that is there and is no bucket name is invalid, not missing.
    assert_eq!(
        pipeline_control_bucket(&loaded, Some("bad bucket".to_owned())),
        Err("control_bucket_invalid")
    );
}
