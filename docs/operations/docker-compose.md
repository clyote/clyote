# Docker Compose: load PokeAPI into PostgreSQL

[`deploy/compose/compose.yaml`](../../deploy/compose/compose.yaml) runs PostgreSQL 17 and one `clyote` load of the bundled [PokeAPI source](../../sources/pokeapi/0.1.1/manifest.yaml) into it. `clyote` alone does the load; no companion tool runs.

> **Validated as a file, not run.** The file was checked against the Compose specification schema. It has not been run: its image is built by [`deploy/Dockerfile`](../../deploy/Dockerfile) in the release profile, and that build was not made for this example. Neither `docker compose config` nor `podman compose config` was available on the host that checked it. Expect to fix details when you run it for the first time, and [open an issue](https://github.com/clyote/clyote/issues) if the file is wrong.

## What it starts

| Service | What it does |
| --- | --- |
| `postgres` | PostgreSQL 17 with the database `clyote`, the role `clyote` and a volume for its data. It is ready when `pg_isready` answers. |
| `create` | Writes the Pipeline `pokeapi-postgres` into the `bundle` volume with `clyote create pipeline`, then exits. |
| `run` | Runs `clyote run` on that Pipeline once the `create` service has completed, then exits. |
| `ollama` | Optional, in the profile `ollama`: a model server for an `enrich` stage. It does not start unless you ask for it. |

`create` and `run` use one image, built from `deploy/Dockerfile` with `CLYOTE_FEATURES=http,postgres-destination`, the slim binary with extract and load alone: the [HTTP source](../reference/sources/api.md) and the [PostgreSQL destination](../reference/destinations/postgres.md), which are separate [build features](build-features.md). The image runs as the user `clyote` and holds the bundled manifests under `/usr/share/clyote/manifests/`, so `--source pokeapi` finds the PokeAPI manifest ([release image](release-image.md)).

The two `clyote` services share the network of the `postgres` service (`network_mode: "service:postgres"`), so they reach the database at `localhost`. That is deliberate: the PostgreSQL destination accepts `ssl_mode: disable` only for a loopback host. For a database at another host name, leave `ssl_mode` out and give the server a certificate, because the default is TLS with host name verification ([TLS](../reference/destinations/postgres.md#tls)).

## The password

The Pipeline holds a reference, never the password: `password_secret: env:POSTGRES_PASSWORD`. Compose gives the variable to the `postgres` service, which uses it to create the role, and to the two `clyote` services, which read it through the reference ([`env:` references](build-features.md#environment-secret-references)).

Copy [`.env.example`](../../deploy/compose/.env.example) to `.env` beside `compose.yaml` and replace the placeholder. Compose stops with a message when the variable is not set. `.env` is ignored by Git; do not commit it.

## Run it

```sh
cd deploy/compose
cp .env.example .env     # replace the placeholder password
docker compose up --build --exit-code-from run
```

The first run builds the image, which compiles `clyote` with all its parts (transform, enrich, `ops` and `mcp`) in the release profile, so the build is long. The command ends with the exit code of `run`.

Each run replaces the table `clyote_pokemon` with the current list, as the `overwrite` write mode says. The table also holds the `_clyote_*` control columns of the [output contract](../reference/output-contract.md). To read a record, start the database again; its data is in the `postgres-data` volume:

```sh
docker compose up --detach postgres
docker compose exec postgres psql --username clyote --dbname clyote \
  --command 'SELECT _clyote_record_json FROM clyote_pokemon LIMIT 1'
docker compose down --volumes     # removes the database and the bundle
```

## A local model (optional)

The load above calls no model. To [enrich](enrich.md#enrich-with-a-local-model-experimental) the table with a model that
stays on the Compose network, start the `ollama` service and pull a model into its volume:

```sh
docker compose --profile ollama up --detach ollama
docker compose --profile ollama exec ollama ollama pull qwen2.5:7b
```

A stage reaches it by the service name, over plain HTTP that the block has to accept:

```yaml
    model:
      provider: ollama
      name: qwen2.5:7b
      endpoint: http://ollama:11434
      allow_private_http: true
```

Like the rest of the file, the service has not been run. It runs on the CPU as written; a GPU needs the settings of your
container engine. `docker compose --profile ollama down --volumes` removes the pulled models with the rest.

## What this example does not cover

- **Pinning.** `deploy/Dockerfile` pins its base images by digest. The file refers to `postgres:17` by tag; pin it by digest for a deployment you keep ([release procedure](release.md#base-images)).
- **Scheduling.** Compose runs the load once. To repeat it, run `docker compose up` from a scheduler; see [orchestrators](orchestrators.md).
- **Other services.** The [PostgreSQL destination](../reference/destinations/postgres.md) was tested against PostgreSQL 17 servers, not against a managed service.
