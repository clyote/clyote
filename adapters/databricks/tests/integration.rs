//! Live check of the Databricks destination against a workspace. Ignored by default, and it returns
//! early unless the operator sets `CLYOTE_TEST_DATABRICKS_HOST`. It has no default workspace,
//! catalog or bucket, because a default would be a shared resource.
//!
//! - `CLYOTE_TEST_DATABRICKS_HOST`: the https origin of the workspace, with no path.
//! - `CLYOTE_TEST_DATABRICKS_WAREHOUSE`: the SQL warehouse id.
//! - `CLYOTE_TEST_DATABRICKS_CATALOG` and `CLYOTE_TEST_DATABRICKS_SCHEMA`: an existing catalog and
//!   schema the token may use.
//! - `CLYOTE_TEST_DATABRICKS_STAGING_BUCKET` and `CLYOTE_TEST_DATABRICKS_STAGING_PREFIX`: the
//!   staging location.
//! - `CLYOTE_TEST_DATABRICKS_PAT_REFERENCE`: the Secret Manager path of the token, such as
//!   `projects/<project>/secrets/<name>`.
//! - `CLYOTE_TEST_DATABRICKS_PAT`: the token value. The test reads it here and gives it only to the
//!   secret port. It is never printed.
//!
//! Run it with `cargo test -p clyote-databricks --test integration -- --ignored --nocapture`.

use std::time::Duration;

use clyote_core::execution::{ExecutionError, SecretPort, SecretValue};
use clyote_databricks::{Config, connect};
use serde_json::{Value, json};

/// Serves the token from the environment. The version names the reference, so a pin can resolve.
struct EnvSecret;

impl SecretPort for EnvSecret {
    fn access(
        &mut self,
        resource: &str,
        _timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        let value =
            std::env::var("CLYOTE_TEST_DATABRICKS_PAT").map_err(|_| ExecutionError::Secret)?;
        Ok(SecretValue {
            version: format!("{resource}/versions/1"),
            value,
        })
    }
}

fn required(name: &str) -> String {
    std::env::var(name)
        .unwrap_or_else(|_| panic!("{name} must be set when CLYOTE_TEST_DATABRICKS_HOST is"))
}

/// The destination document the environment describes, or `None` when the test is not opted in.
fn document_from_env() -> Option<Value> {
    std::env::var("CLYOTE_TEST_DATABRICKS_HOST").ok()?;
    Some(json!({
        "type": "databricks",
        "host": required("CLYOTE_TEST_DATABRICKS_HOST"),
        "warehouse_id": required("CLYOTE_TEST_DATABRICKS_WAREHOUSE"),
        "catalog": required("CLYOTE_TEST_DATABRICKS_CATALOG"),
        "target_schema": required("CLYOTE_TEST_DATABRICKS_SCHEMA"),
        "staging_bucket": required("CLYOTE_TEST_DATABRICKS_STAGING_BUCKET"),
        "staging_prefix": required("CLYOTE_TEST_DATABRICKS_STAGING_PREFIX"),
        "pat_secret": required("CLYOTE_TEST_DATABRICKS_PAT_REFERENCE"),
    }))
}

#[test]
#[ignore = "needs a Databricks workspace; set the CLYOTE_TEST_DATABRICKS_* variables"]
fn the_warehouse_answers_the_configured_token() {
    let Some(doc) = document_from_env() else {
        eprintln!("skipped: CLYOTE_TEST_DATABRICKS_HOST is not set");
        return;
    };
    let config = Config::parse(&doc).expect("the environment describes a valid destination");
    let (mut api, pins) = connect(&config, &mut EnvSecret, None, Duration::from_secs(60))
        .expect("the token resolves and a client opens");
    assert_eq!(pins.len(), 1, "one secret version is pinned");
    api.check(Duration::from_secs(60))
        .expect("the warehouse answers SELECT 1");
}
