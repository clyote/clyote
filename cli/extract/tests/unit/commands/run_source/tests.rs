use serde_json::json;

use super::*;

fn pipeline(manifest: &str, stream: Value) -> Value {
    json!({
        "source": {"manifest": manifest},
        "destination": {"manifest": "local"},
        "streams": [stream],
    })
}

fn why(document: &Value, asked: &str, streams: &[&str]) -> Option<String> {
    let streams: Vec<String> = streams.iter().map(|&stream| stream.to_owned()).collect();
    other(document, asked, &[], &[], &streams)
}

#[test]
fn another_version_or_another_manifest_than_the_one_typed_is_not_run() {
    let orders = json!({"name": "orders", "sync_mode": "full_refresh"});
    let published = pipeline("official:shop@1.2.0", orders.clone());
    for asked in ["official:shop@1.3.0", "shop@1.3.0"] {
        assert_eq!(
            why(&published, asked, &[]).as_deref(),
            Some("reads official:shop@1.2.0, not official:shop@1.3.0"),
            "{asked}"
        );
    }
    for asked in ["shop", "official:shop", "official:shop@1.2.0", "shop@1.2.0"] {
        assert_eq!(why(&published, asked, &[]), None, "{asked}");
    }
    let own = pipeline("shop", orders);
    assert_eq!(
        why(&own, "official:shop", &[]).as_deref(),
        Some("reads shop, not official:shop")
    );
    assert_eq!(why(&own, "shop", &[]), None);
}

#[test]
fn a_stream_is_the_one_read_by_its_name_its_namespace_and_its_mode() {
    let table = json!({"name": "orders", "namespace": "public", "sync_mode": "full_refresh"});
    let database = pipeline("postgres", table);
    for same in ["orders", "public/orders", "public/orders:full_refresh"] {
        assert_eq!(why(&database, "postgres", &[same]), None, "{same}");
    }
    for another in ["sales/orders", "public/items", "public/orders:incremental"] {
        assert!(
            why(&database, "postgres", &[another])
                .is_some_and(|why| why.starts_with("was made with other values or streams")),
            "{another}"
        );
    }
}
