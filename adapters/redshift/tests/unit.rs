//! Unit tests for `clyote-redshift`: SigV4 signing, quoting, the polling state machine, the client
//! token, and the destination document.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use clyote_redshift::{
    DataApiConfig, DataApiError, DataApiHttpResponse, DataApiMethod, PollState, RedshiftHttpPort,
    RedshiftTarget, check_destination_document, classify_response, client_token_for_run,
    execute_statement, qualified_table, quote_ident, sign_data_api_request,
};
use clyote_s3_client::StaticCredentials;
use serde_json::json;

#[test]
fn quote_ident_escapes_double_quotes() {
    assert_eq!(quote_ident("orders"), "\"orders\"");
    assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    assert_eq!(
        quote_ident("x\"; DROP TABLE y; --"),
        "\"x\"\"; DROP TABLE y; --\""
    );
    assert_eq!(
        qualified_table("analytics", "orders"),
        "\"analytics\".\"orders\""
    );
}

#[test]
fn client_token_is_deterministic_and_within_limit() {
    let t1 = client_token_for_run("conn-1:run-42");
    let t2 = client_token_for_run("conn-1:run-42");
    let t3 = client_token_for_run("conn-1:run-43");
    assert_eq!(t1, t2);
    assert_ne!(t1, t3);
    assert!(t1.len() <= 64);
}

#[test]
fn sigv4_signs_redshift_data_api_headers() {
    let creds = StaticCredentials::new(
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        None,
    );
    let headers = sign_data_api_request(
        "BatchExecuteStatement",
        "https://redshift-data.us-east-1.amazonaws.com/",
        "us-east-1",
        "{\"Sqls\":[\"SELECT 1\"]}",
        &creds.0,
        1_700_000_000,
    )
    .expect("signing should succeed");

    assert_eq!(
        headers.get("x-amz-target").map(String::as_str),
        Some("RedshiftData.BatchExecuteStatement")
    );
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("application/x-amz-json-1.1")
    );
    let auth = headers.get("authorization").expect("authorization header");
    assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20231114/us-east-1/redshift-data/aws4_request"));
    assert!(auth.contains("SignedHeaders=content-type;host;x-amz-date;x-amz-target"));
}

#[test]
fn polling_state_machine_classifies_statuses() {
    for s in ["SUBMITTED", "PICKED", "STARTED"] {
        let resp = DataApiHttpResponse {
            status: 200,
            body: format!("{{\"Status\":\"{s}\"}}"),
        };
        assert_eq!(classify_response(&resp).unwrap(), PollState::Pending);
    }
    let finished = DataApiHttpResponse {
        status: 200,
        body: "{\"Status\":\"FINISHED\"}".to_owned(),
    };
    assert_eq!(classify_response(&finished).unwrap(), PollState::Finished);

    let aborted = DataApiHttpResponse {
        status: 200,
        body: "{\"Status\":\"ABORTED\"}".to_owned(),
    };
    assert_eq!(classify_response(&aborted).unwrap(), PollState::Aborted);

    let failed = DataApiHttpResponse {
        status: 200,
        body: "{\"Status\":\"FAILED\",\"Error\":\"division by zero\"}".to_owned(),
    };
    assert_eq!(
        classify_response(&failed).unwrap(),
        PollState::Failed("division by zero".to_owned())
    );

    let throttled = DataApiHttpResponse {
        status: 429,
        body: "TooManyRequests".to_owned(),
    };
    assert!(matches!(
        classify_response(&throttled),
        Err(DataApiError::ExecutionFailed { status: 429, .. })
    ));
}

/// Answers the Data API from a queue and records the action of each request.
struct Scripted {
    answers: VecDeque<&'static str>,
    actions: Vec<String>,
}

impl RedshiftHttpPort for Scripted {
    fn send(
        &mut self,
        _: DataApiMethod,
        _: &str,
        headers: &BTreeMap<String, String>,
        _: &str,
    ) -> Result<DataApiHttpResponse, String> {
        self.actions.push(headers["x-amz-target"].clone());
        let body = self.answers.pop_front().expect("an answer is scripted");
        Ok(DataApiHttpResponse {
            status: 200,
            body: body.to_owned(),
        })
    }
}

#[test]
fn a_statement_still_running_is_polled_until_it_finishes() {
    let mut http = Scripted {
        answers: VecDeque::from([
            r#"{"Id":"statement-1"}"#,
            r#"{"Status":"STARTED"}"#,
            r#"{"Status":"FINISHED"}"#,
        ]),
        actions: Vec::new(),
    };
    let config = DataApiConfig {
        region: "us-east-1".to_owned(),
        target: RedshiftTarget::Serverless {
            workgroup_name: "wg-test".to_owned(),
            database: "dev".to_owned(),
            secret_arn: None,
        },
        endpoint_override: None,
        poll_interval: Duration::from_millis(1),
        poll_timeout: Duration::from_secs(5),
    };
    let creds = StaticCredentials::new("AKIATEST", "SECRETTEST", None);
    let id = execute_statement(
        &mut http,
        &config,
        &creds,
        "SELECT 1",
        &[],
        "token-1",
        1_700_000_000,
    )
    .expect("the statement finishes");

    assert_eq!(id, "statement-1");
    assert_eq!(
        http.actions,
        [
            "RedshiftData.ExecuteStatement",
            "RedshiftData.DescribeStatement",
            "RedshiftData.DescribeStatement",
        ]
    );
}

#[test]
fn destination_document_validation() {
    let valid = json!({
        "region": "us-east-1",
        "database": "dev",
        "target_schema": "public",
        "workgroup_name": "default-wg",
        "s3_bucket": "my-bucket",
        "iam_role_arn": "arn:aws:iam::123456789012:role/RedshiftRead"
    });
    assert!(check_destination_document(&valid).is_ok());

    let both = json!({
        "region": "us-east-1",
        "database": "dev",
        "target_schema": "public",
        "cluster_identifier": "c1",
        "workgroup_name": "wg1",
        "s3_bucket": "my-bucket",
        "iam_role_arn": "arn:aws:iam::123456789012:role/RedshiftRead"
    });
    assert!(check_destination_document(&both).is_err());
}

/// The check of an existing table compares what the service reports with what a `CREATE TABLE`
/// of this destination makes, so the two spellings of every kind must say the same thing.
#[test]
fn the_catalog_spelling_of_every_column_kind_agrees_with_its_definition() {
    use clyote_redshift::ColumnKind;
    let kinds = [
        (
            ColumnKind::Text,
            "VARCHAR(65535)",
            "character varying",
            Some(65_535),
            None,
        ),
        (
            ColumnKind::Json,
            "VARCHAR(65535)",
            "character varying",
            Some(65_535),
            None,
        ),
        (ColumnKind::BigInt, "BIGINT", "bigint", None, None),
        (
            ColumnKind::Double,
            "DOUBLE PRECISION",
            "double precision",
            None,
            None,
        ),
        (
            ColumnKind::Decimal {
                precision: 18,
                scale: 4,
            },
            "DECIMAL(18, 4)",
            "numeric",
            None,
            Some((18, 4)),
        ),
        (ColumnKind::Boolean, "BOOLEAN", "boolean", None, None),
        (ColumnKind::Date, "DATE", "date", None, None),
        (
            ColumnKind::Timestamp,
            "TIMESTAMP",
            "timestamp without time zone",
            None,
            None,
        ),
        (
            ColumnKind::TimestampTz,
            "TIMESTAMPTZ",
            "timestamp with time zone",
            None,
            None,
        ),
        (
            ColumnKind::Time,
            "TIME",
            "time without time zone",
            None,
            None,
        ),
    ];
    for (kind, sql, data_type, length, numeric) in kinds {
        let catalog = kind.catalog();
        assert_eq!(kind.sql(), sql);
        assert_eq!(catalog.data_type, data_type, "{sql}");
        assert_eq!(catalog.length, length, "{sql}");
        assert_eq!(catalog.numeric, numeric, "{sql}");
    }
}
