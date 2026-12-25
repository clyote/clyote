# google-ads source

Reads the account, campaigns, ad groups and ads of one Google Ads account, and daily numbers by campaign and by ad group. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The synthetic answers written for its requests and rows are in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is a service account with a JSON key, added to the Ads account as a user (`customer_id`, `start_date` and `service_account_key`). A new Cloud project reads test accounts only: apply for access before the first real row. `clyote show manifest google-ads` prints the manifest's description, with the steps to sign in, its settings, limits and streams.

The manifest names one version of the Google Ads API, v26, which Google says ends in November 2027: take a newer version of the manifest before then ([sunset dates](https://developers.google.com/google-ads/api/docs/sunset-dates)).

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest google-ads[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.4.4 | 2026-12-25 | The first published version. |
