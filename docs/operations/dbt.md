# dbt

Clyote loads the data. dbt builds models on what was loaded. Clyote does not install, configure or start dbt: a shell line or an orchestrator runs one after the other.

The example project is [`deploy/orchestrators/dbt/`](../../deploy/orchestrators/dbt/README.md).

## `transform:` or dbt

| Use | When |
|---|---|
| A [`transform:` stage](transform.md) of the Pipeline | The data is files in a folder or a bucket and there is no warehouse, or one short job is enough. |
| dbt | The data lands in a warehouse and the team already has models there. |

Do not do the same transformation in both.

## On a laptop

This form needs the released `clyote` executable and dbt with its DuckDB adapter. The example reads the orders of a shop at `https://api.example.com/v1/`, an example address: put the address of your own API in `manifests/shop/manifest.yaml`. Clyote writes Parquet on your machine, `clyote export pipeline` writes one committed state as plain files, and dbt reads those files.

The Pipeline:

```yaml
api_version: clyote/v1
kind: pipeline
id: orders

extract:
  source:
    manifest: shop
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: overwrite
```

The commands, in the folder of the project:

```sh
pip install -r ../requirements-dbt.txt
clyote run pipeline pipelines/orders/pipeline.yaml
rm -rf export && clyote export pipeline pipelines/orders/pipeline.yaml --out export
dbt build
dbt show --select orders_by_day --limit 30
```

`export` writes one folder for each stream: `export/orders/part-00000000.parquet`. It does not write over a file. A second export into the same folder is refused with `export_output_exists` (exit 2), so remove the folder first.

Never let dbt read `control/`, Clyote's own store: it also holds objects that are not committed or were replaced. `data/orders/` has the committed rows as files too, but while a run with `overwrite` replaces them a reader can see the old and the new ones. The export is one committed state.

The source of the dbt project, `models/sources.yml`, names the exported files. `external_location` is how the DuckDB adapter of dbt reads files as a source:

```yaml
version: 2
sources:
  - name: clyote
    config:
      meta:
        external_location: "export/{name}/*.parquet"
    tables:
      - name: orders
        config:
          loaded_at_field: _clyote_loaded_at
          freshness:
            warn_after:
              count: 24
              period: hour
            error_after:
              count: 72
              period: hour
        columns:
          - name: id
            data_tests:
              - unique
              - not_null
```

The files hold the typed columns of the stream (`id`, `total`, `status`, `created_at` and the others), the whole record in `_clyote_record_json`, and the [control columns](../reference/output-contract.md), `_clyote_loaded_at` among them. `dbt build` does not check freshness; `dbt source freshness` does.

The staging model, `models/stg_orders.sql`:

```sql
select
    id,
    total,
    status,
    created_at,
    _clyote_loaded_at as loaded_at
from {{ source('clyote', 'orders') }}
```

The summary table, `models/orders_by_day.sql`:

```sql
select
    cast(created_at at time zone 'UTC' as date) as order_day,
    count(*) as orders,
    round(sum(total), 2) as revenue
from {{ ref('stg_orders') }}
where status <> 'cancelled'
group by 1
order by 1
```

Both models are tables in `warehouse.duckdb`, so the results stay when the next export replaces the files. With `write_mode: append` the committed rows would hold every load again, and the `unique` test would fail.

The released `clyote` can also write a DuckDB file itself (`type: duckdb`), with no export step; a default build from source cannot.

## In a warehouse

The destination is `postgres` or `bigquery`. There is no export step: the sources of dbt name the tables Clyote writes. Neither form below was run.

### PostgreSQL

```yaml
api_version: clyote/v1
kind: pipeline
id: orders

extract:
  source:
    manifest: shop
  destination:
    manifest: postgres
    config:
      host: db.internal.example.com
      database: warehouse
      username: clyote
      target_schema: raw
    secrets:
      password_secret: env:PGPASSWORD
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: overwrite
```

The table is `raw.clyote_orders`: `<table_prefix>_<stream>` in the `target_schema` ([PostgreSQL destination](../reference/destinations/postgres.md)). `identifier` gives it the name the models already use, so the models above stay as they are:

```yaml
version: 2
sources:
  - name: clyote
    schema: raw
    tables:
      - name: orders
        identifier: clyote_orders
```

Keep the tests and the freshness rule of the laptop form. In `profiles.yml`, use `type: postgres` (package `dbt-postgres`):

```yaml
clyote_example:
  target: warehouse
  outputs:
    warehouse:
      type: postgres
      host: db.internal.example.com
      port: 5432
      user: dbt
      password: "{{ env_var('DBT_PASSWORD') }}"
      dbname: warehouse
      schema: marts
      threads: 1
```

### BigQuery

The destination, in the `extract` block of the same Pipeline:

```yaml
extract:
  destination:
    manifest: bigquery
    config:
      project: example-project
      dataset: raw
      location: US
```

It also needs `CLYOTE_CONTROL_BUCKET` ([BigQuery destination](../reference/destinations/bigquery.md)). A BigQuery table name is `<table_prefix>_` and a hash, not the stream name. A successful run prints it on the line `Committed BigQuery table: <project>.<dataset>.<table>`, and `--json` lists it in `bigquery_outputs`. Put it in `identifier`:

```yaml
version: 2
sources:
  - name: clyote
    database: example-project
    schema: raw
    tables:
      - name: orders
        identifier: clyote_<hash of this stream>
```

In `profiles.yml`, use `type: bigquery` (package `dbt-bigquery`):

```yaml
clyote_example:
  target: warehouse
  outputs:
    warehouse:
      type: bigquery
      method: oauth
      project: example-project
      dataset: marts
      location: US
      threads: 1
```

## An Airflow DAG

[`airflow/clyote_dbt_dag.py`](../../deploy/orchestrators/airflow/clyote_dbt_dag.py) is the warehouse form as two tasks, in one image that holds `clyote` and dbt. `.extract` after the Pipeline loads and runs no stage of the Pipeline.

```python
extract = BashOperator(
    task_id="extract",
    bash_command=(
        "clyote run pipeline pipelines/orders/pipeline.yaml.extract "
        '--idempotency-key "$CLYOTE_KEY" --json'
    ),
    cwd=PROJECT_DIR,
    env={"CLYOTE_KEY": KEY},
    append_env=True,
)
build = BashOperator(task_id="dbt_build", bash_command="dbt build", cwd=PROJECT_DIR)

extract >> build
```

`PROJECT_DIR` holds the Pipeline and the dbt project of the warehouse form. `KEY` is one for each try ([Keys and retries](orchestrators.md#keys-and-retries)). Set `max_active_runs=1`.

## What was checked

| What | Where |
|---|---|
| The laptop form: `clyote run pipeline`, `export`, `dbt build`, again after a second load with one more row, the row counts, and `dbt source freshness` once. A file on the loopback address takes the place of the example address | The job `dbt` of [`orchestrators.yml`](../../.github/workflows/orchestrators.yml), with a build of the default features |
| The DAG imports, `extract` runs before `dbt_build`, and its key renders | The job `airflow` |
| The PostgreSQL and BigQuery forms, and the DAG against a warehouse | Not run |

Statements about dbt, its adapters and Airflow beyond what these jobs check are unverified.
