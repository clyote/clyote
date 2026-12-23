# Source types and what proves them

Each source type has a page with its settings, its limits and what was tested. This page says, for the
databases, which tests run against a real server. The words of the status are those of the
[source index](../reference/sources/README.md).

| Source type | Status | Tests against a real server | Page |
| --- | --- | --- | --- |
| `postgres` | Tested; change capture is Experimental | PostgreSQL 17 in a container, in the `postgres` job of the Gate: whole tables, integer and date cursors, JSON, limits, a retry, and change capture | [PostgreSQL](../reference/sources/postgres.md) |
| `mysql` | Tested; change capture is Experimental | MySQL 8.4 in a container, in the `mysql` job of the Gate: whole tables, cursors and change capture | [MySQL](../reference/sources/mysql.md) |
| `mssql` | Experimental | SQL Server 2022 in a container, in the `mssql` job of the Gate: whole tables, cursors and change capture | [SQL Server](../reference/sources/mssql.md) |
| `bigquery` | Experimental | none: the tests run against a stand-in of the API | [BigQuery](../reference/sources/bigquery.md) |
| `duckdb` | Tested; not in a default build from source | a DuckDB file | [DuckDB](../reference/sources/duckdb.md) |

The tests run through the `clyote` executable, from the source to a committed destination. No test runs against a
managed service of a cloud provider, so a service that differs from the server in the container (its log settings,
its privileges, its character sets) is not proven here.

An API needs no source type of its own: see [Create a manifest](../operations/create-a-manifest.md).
