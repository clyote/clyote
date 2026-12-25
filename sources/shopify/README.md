# shopify source

Reads the orders, customers, products, product variants, inventory items and locations of your own Shopify store. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is the client id and client secret of an app of your own (`shop`, `client_id` and `client_secret`), or the permanent token of an older app (`auth_mode: access_token` and `access_token`). `clyote show manifest shopify` prints the manifest's description, with its scopes, settings, limits and streams.

The manifest names one version of the GraphQL Admin API, which Shopify supports until 2027-10-16: take a newer version of the manifest before then.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest shopify[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.3.1 | 2026-12-25 | The first published version. |
