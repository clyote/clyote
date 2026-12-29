# dbt after Clyote, on a laptop

A small dbt project over data that Clyote loads: the orders of an example shop, one staging model, one summary table and their tests. It needs the released `clyote` executable. The address of the shop in `manifests/shop/manifest.yaml`, `https://api.example.com/v1/`, is an example: put the address of your own API there before step 1. The page [dbt](../../../docs/operations/dbt.md) says when to use dbt and when a `transform:` stage, and shows the form for a warehouse.

```sh
pip install -r ../requirements-dbt.txt
```

Then, in this folder:

```sh
# 1. Load on this machine, as Parquet.
clyote run pipeline pipelines/orders/pipeline.yaml

# 2. Write the committed rows as plain files, one folder for each stream: export/orders/.
#    `export` does not write over a file, so remove the folder of the last export first.
rm -rf export && clyote export pipeline pipelines/orders/pipeline.yaml --out export

# 3. Build and test the models over those files.
dbt build

# 4. Look at the result.
dbt show --select orders_by_day --limit 30
```

Never let dbt read `control/`, Clyote's own store: it also holds objects that are not committed or were replaced. `data/orders/` has the committed rows as files too, but while a run replaces them a reader can see the old and the new ones. The export is one committed state.

| File | What it holds |
|---|---|
| `pipelines/orders/pipeline.yaml` | One load, `full_refresh` with `overwrite`, into the `local` destination, without a `path` |
| `manifests/shop/manifest.yaml` | The manifest of the example shop, with an example address |
| `models/sources.yml` | The exported files as a source, a `unique` and `not_null` test, and a freshness rule on `_clyote_loaded_at` |
| `models/stg_orders.sql`, `models/orders_by_day.sql` | The staging model and the summary table |
| `profiles.yml` | The DuckDB file `warehouse.duckdb`, where dbt keeps its tables. No secret |

`dbt build` does not check freshness; `dbt source freshness` does.

## A warehouse instead

With a `postgres` or `bigquery` destination there is no export step: dbt reads the tables Clyote writes.

| Change | PostgreSQL | BigQuery |
|---|---|---|
| Destination in the Pipeline | `postgres` | `bigquery` |
| dbt adapter | `dbt-postgres` | `dbt-bigquery` |
| `type` in `profiles.yml` | `postgres` | `bigquery` |
| `models/sources.yml` | `schema` is the destination's `target_schema`, the table is `clyote_orders`; no `external_location` | `schema` is the dataset, `identifier` is the table name the run prints; no `external_location` |

The YAML for both is in [dbt](../../../docs/operations/dbt.md#in-a-warehouse). Neither was run.

The released `clyote` can also write a DuckDB file itself (`type: duckdb`), with no export step; a default build from source cannot.

## Status

A hosted job (`dbt` in [`orchestrators.yml`](../../../.github/workflows/orchestrators.yml)) builds `clyote`, runs steps 1 to 3 on this project twice, with `dbt source freshness` once, and checks the row counts. It reads a file on the loopback address in place of the example address. [`airflow/clyote_dbt_dag.py`](../airflow/clyote_dbt_dag.py) is the warehouse form as a DAG.
