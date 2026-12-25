//! Where the Azure login of a machine may be sent without being named.

use clyote_core::destinations::Identity;

/// The Azure login of a machine, and the domains only Azure answers Blob Storage on.
pub(crate) const AZURE_IDENTITY: Identity = Identity {
    name: "Azure",
    domains: &[
        "blob.core.windows.net",
        "blob.core.usgovcloudapi.net",
        "blob.core.chinacloudapi.cn",
        "blob.storage.azure.net",
    ],
};

#[cfg(test)]
mod tests {
    use super::AZURE_IDENTITY;
    use clyote_core::destinations::identity_may_go_to;

    #[test]
    fn the_azure_login_goes_to_the_blob_domains_over_https_and_to_this_machine() {
        for url in [
            "https://orders.blob.core.windows.net/raw",
            "https://orders.blob.core.usgovcloudapi.net/raw",
            "https://orders.blob.core.chinacloudapi.cn/raw",
            "https://orders.z12.blob.storage.azure.net/raw",
            "https://[::1]:10000/orders",
        ] {
            assert!(identity_may_go_to(AZURE_IDENTITY, url, ""), "{url}");
        }
        for url in [
            "https://bigquery.googleapis.com/v2",
            "https://orders.dfs.core.windows.net/raw",
            "https://orders.web.core.windows.net/raw",
        ] {
            assert!(!identity_may_go_to(AZURE_IDENTITY, url, ""), "{url}");
        }
    }
}
