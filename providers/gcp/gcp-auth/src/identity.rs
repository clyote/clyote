//! Where the Google login of a machine may be sent without being named.

use clyote_core::destinations::Identity;

/// The Google login of a machine, and the domain only Google answers on.
pub const GOOGLE_IDENTITY: Identity = Identity {
    name: "Google",
    domains: &["googleapis.com"],
};

#[cfg(test)]
mod tests {
    use super::GOOGLE_IDENTITY;
    use clyote_core::destinations::identity_may_go_to;

    #[test]
    fn the_google_login_goes_to_googleapis_over_https_and_to_this_machine() {
        for url in [
            "https://bigquery.googleapis.com/bigquery/v2",
            "https://googleapis.com",
            "https://PubSub.GoogleAPIs.com./v1",
            "https://sheets.googleapis.com:443/v4",
            "https://bigquery.p.googleapis.com/bigquery/v2",
            "http://127.0.0.1:8080/v1",
            "http://localhost:8085",
        ] {
            assert!(identity_may_go_to(GOOGLE_IDENTITY, url, ""), "{url}");
        }
        for url in [
            "https://gateway.example/v1",
            "https://googleapis.com.other.example/v1",
            "https://xgoogleapis.com/v1",
            "https://googleapis.com@other.example/v1",
            "https://service.run.app/v1",
            "https://bigquery.googleapis.com:8443/v2",
            "http://bigquery.googleapis.com/v2",
            "https://orders.blob.core.windows.net/raw",
        ] {
            assert!(!identity_may_go_to(GOOGLE_IDENTITY, url, ""), "{url}");
        }
    }
}
