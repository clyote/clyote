# meta-ads source

Reads the campaigns, ad sets, ads, ad creatives and daily insights by ad of one Meta ad account. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is the access token of a system user with `ads_read` (`account_id`, `start_date` and `access_token`). `clyote show manifest meta-ads` prints the manifest's description, with the steps to sign in, its settings, limits and streams.

The manifest names one version of the Marketing API, v27.0, released on 2026-11-04. Meta releases a new version about every four months and has not published when v27.0 ends: see [its table of versions](https://developers.facebook.com/documentation/ads-commerce/marketing-api/marketing-api-changelog/versions), and take a newer version of the manifest when there is one.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest meta-ads[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.1.0 | 2026-12-25 | The first published version. |
