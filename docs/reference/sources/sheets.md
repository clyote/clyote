# Google Sheets source

## At a glance

| Fact | sheets |
|---|---|
| Status | Experimental. |
| Cargo feature | `sheets` (in the `clyote` executable by default) |
| Sync modes | `full_refresh` only. A tab has no cursor, so `incremental` is refused. |
| Change capture | No. |
| What a stream is | One tab of one spreadsheet. The source is read-only. |
| Required settings | `spreadsheet` (the ID or the URL). |
| Against a real server | Tested against a recording transport. Not run against the live service. |


Clyote's Google Sheets source family, in `clyote-sheets` (`sources/sheets`) behind the `sheets` feature.

The manifest is a document of `kind: sheets` that declares each tab and its columns. A Pipeline names it by its id and
gives `spreadsheet` in `source.config`.

```yaml
api_version: clyote/v1
kind: sheets
sheets:
  - name: Orders
    columns:
      - order_id
      - customer
      - total
```

What it does:

- One spreadsheet per pipeline, given as its ID or its URL. Each tab is one stream.
- Full refresh only. A tab has no cursor, so `incremental` is refused.
- Every value is a string. A short row yields null for its missing cells.
- A tab is read to the last row of its grid. Blank rows are skipped, wherever they are.
- A cell is read as the sheet shows it, so a number that its format rounds is read rounded.
- One request for each run asks the spreadsheet how many rows each tab has. Rows added while a run
  is reading are read by the next one.
- Access is read-only (`spreadsheets.readonly`), for a machine user: the process's Application
  Default Credentials, which on Google Cloud is the attached service account, with no key in the
  pipeline. The spreadsheet must be shared with that account, as Viewer.
- Rate limits and transient failures: 429 and 5xx responses retry up to five attempts, honoring
  `Retry-After` and otherwise backing off 1, 2, 4 and 8 seconds.

Limits:

- Compilation is offline, so the manifest declares each tab's columns instead of
  discovering them. The first row of a tab must name exactly those columns, or the run fails before
  any data is read. Duplicate headers are not renamed.
- `batch_size` is the rows read per
  request, 1 to 10000, default 1000. After an answer with no row, the next request asks for twice
  as many, so that a large empty grid takes few requests. When a wider range meets rows again, they
  are read in batches of this size.
- Named ranges, cell ranges other than whole tabs, and non-grid sheets are not supported.

Authentication is shared, not copied. The BigQuery and Sheets adapters both use
`GoogleAdcTokenProvider`, which takes the OAuth scopes as a parameter. Cloud Storage still builds
its own client credentials and does not use this provider yet.

Live proof is pending. It needs the Sheets API enabled in the project, Application Default
Credentials that carry the `spreadsheets.readonly` scope, and a test spreadsheet shared with that
account.
