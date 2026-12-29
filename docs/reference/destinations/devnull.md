# devnull destination

Reads the source and discards every record. Use it to test a manifest or to measure a source. Full refresh only. `clyote run pipeline --json` reports the total under `devnull_outputs`, a list of one row with `records`.

## At a glance

| Fact | devnull |
|---|---|
| Evidence | Tested. |
| Stability | Stable |
| Cargo feature | Always compiled |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | none |
| Deduplication | No. The modes are accepted and nothing is stored. |
| Formats | none |
| How a commit becomes visible | None. Nothing is stored and no committed view exists. |
| Schema drift | No. The destination keeps no typed columns to change. |
| `clyote repair pipeline` | No. `clyote repair pipeline` is refused with `CLY-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: no. `reset state`: no. `ops clean`: no. `repartition`: no. |
| Required settings | none |
| Against a live service | Runs anywhere; it discards every record. |
