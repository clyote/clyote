# dbt after Clyote, on a laptop

A small dbt project over data that Clyote loads: the public [PokeAPI](https://pokeapi.co) list of Pokémon, one staging model, one summary table and their tests. It needs the released `clyote` executable and no account. The page [dbt](../../../docs/operations/dbt.md) says when to use dbt and when a `transform:` stage, and shows the form for a warehouse.

```sh
pip install -r ../requirements-dbt.txt
```

Then, in this folder:

```sh
# 1. Load into a local directory, as Parquet.
clyote run pipelines/pokeapi/pipeline.yaml

# 2. Write the committed rows as plain files, one folder for each stream: export/pokemon/.
#    `export` does not write over a file, so remove the folder of the last export first.
rm -rf export && clyote export pipelines/pokeapi/pipeline.yaml --out export

# 3. Build and test the models over those files.
dbt build

# 4. Look at the result.
dbt show --select pokemon_by_first_letter --limit 30
```

Never let dbt read the destination's own folder (`pipelines/pokeapi/data/`): it also holds files that are not committed or were replaced.

| File | What it holds |
|---|---|
| `pipelines/pokeapi/pipeline.yaml` | One load, `full_refresh` with `overwrite`, into the `local` destination |
| `manifests/pokeapi/manifest.yaml` | A copy of the PokeAPI manifest of this release |
| `models/sources.yml` | The exported files as a source, a `unique` and `not_null` test, and a freshness rule on `_clyote_loaded_at` |
| `models/stg_pokemon.sql`, `models/pokemon_by_first_letter.sql` | The staging model and the summary table |
| `profiles.yml` | The DuckDB file `warehouse.duckdb`, where dbt keeps its tables. No secret |

`dbt build` does not check freshness; `dbt source freshness` does.

## A warehouse instead

With a `postgres` or `bigquery` destination there is no export step: dbt reads the tables Clyote writes.

| Change | PostgreSQL | BigQuery |
|---|---|---|
| Destination in the Pipeline | `postgres` | `bigquery` |
| dbt adapter | `dbt-postgres` | `dbt-bigquery` |
| `type` in `profiles.yml` | `postgres` | `bigquery` |
| `models/sources.yml` | `schema` is the destination's `target_schema`, the table is `clyote_pokemon`; no `external_location` | `schema` is the dataset, `identifier` is the table name the run prints; no `external_location` |

The YAML for both is in [dbt](../../../docs/operations/dbt.md#in-a-warehouse). Neither was run.

The released `clyote` can also write a DuckDB file itself (`type: duckdb`), with no export step; a default build from source cannot.

## Status

A hosted job (`dbt` in [`orchestrators.yml`](../../../.github/workflows/orchestrators.yml)) builds `clyote`, runs steps 1 to 3 on this project twice, with `dbt source freshness` once, and checks the row counts. It reads a file on the loopback address in place of PokeAPI. [`airflow/clyote_dbt_dag.py`](../airflow/clyote_dbt_dag.py) is the warehouse form as a DAG.
