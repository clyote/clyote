# Docker Compose: PostgreSQL and `clyote serve`

[`deploy/compose/`](../../deploy/compose/compose.yaml) runs PostgreSQL 17 and `clyote serve` from the published image. Nothing is built. The rows and the control records of Clyote are in one database, and no port is open outside the machine. A second profile adds Grafana with a dashboard of the runs.

The example Pipeline, `orders`, loads the CSV files of [`project/data/`](../../deploy/compose/project/data/orders.csv) into the table `clyote_orders` every minute, one row for each order id.

## Run it

You need Docker with Compose 2.20 or later, and a copy of the `deploy/compose` folder.

```sh
cd deploy/compose
cp .env.example .env     # replace the three passwords
docker compose up --detach
```

The first run starts at the next full minute. Then:

```sh
docker compose logs clyote
docker compose exec postgres psql --username clyote --dbname clyote \
  --command 'SELECT id, status, amount, updated_at FROM clyote_orders ORDER BY id'
```

Put another CSV file with the same columns into `project/data/`. The next run reads it: a new id adds a row, and an id that exists replaces its row. A run that finds no new file is idle and records nothing. The files must be readable by any user of the machine, because `clyote` runs as the user 65532.

`docker compose down` stops the services and keeps the database. `docker compose down --volumes` removes it.

## What it starts

| Service | Profile | What it does |
| --- | --- | --- |
| `postgres` | always | PostgreSQL 17 with the database `clyote`, the role `clyote` and the volume `postgres-data`. It publishes no port. |
| `clyote` | always | `clyote serve --serve-project` over the folder `project/`, mounted read only. It keeps the schedule of each Pipeline and starts the runs. |
| `grafana-role` | `grafana` | Waits for the first run, creates the role `clyote_reader` and exits. |
| `grafana` | `grafana` | Grafana on `http://127.0.0.1:3000` with the dashboard `Clyote runs`. |
| `ollama` | `ollama` | A model server for an `enrich` stage. |

The images of PostgreSQL, Grafana and Ollama are pinned by digest, and Clyote by its release version. To run an image you built, set `CLYOTE_IMAGE` in `.env`; to pin the release by digest, set it to the reference that [`deploy/resolve-image.sh`](deployment-contract.md#resolve-a-release-image) prints.

`clyote` shares the network of the `postgres` service (`network_mode: "service:postgres"`), so it reaches the database at `localhost`. That is deliberate: the PostgreSQL destination accepts `ssl_mode: disable` only for a loopback host. For a database at another host name, leave `ssl_mode` out and give the server a certificate, because the default is TLS with host name verification ([TLS](../reference/destinations/postgres.md#tls)).

The address of `clyote serve` itself is on that loopback too, so it needs no token and nothing outside the two services reaches it.

## The passwords

`.env` holds three passwords, and Compose stops with a message while one is not set. Use letters and digits, because Compose reads a `$` in a value as the start of a variable. `.env` is ignored by Git; do not commit it.

- `POSTGRES_PASSWORD`: the role `clyote`. The Pipeline holds a reference to it, never the value: `password_secret: env:POSTGRES_PASSWORD` ([`env:` references](build-features.md#environment-secret-references)). PostgreSQL reads it when it creates the volume; to change it later, change it in the database too.
- `GRAFANA_DB_PASSWORD`: the role `clyote_reader`. `grafana-role` sets it again at every start.
- `GRAFANA_ADMIN_PASSWORD`: the user `admin` of Grafana. Grafana reads it when it creates its volume.

## Grafana

```sh
docker compose --profile grafana up --detach
```

Open `http://127.0.0.1:3000` and sign in as `admin`. The dashboard shows the runs, the failed runs, the records each stream wrote and how long each run took. It reads two of the [views of the runs](run-tables.md) that Clyote makes in the database from 0.4.2 on, `clyote_control_runs` and `clyote_control_run_streams`. With an earlier image `grafana-role` waits five minutes, says that the views do not exist and fails.

Grafana connects as `clyote_reader`, which can read those two views and nothing else: not the tables of rows, not the control table under the views. The column `cursor_after` of `clyote_control_run_streams` holds the cursor value, which is data of the source. The dashboard is read from [`grafana/runs.json`](../../deploy/compose/grafana/runs.json); to change it, edit a copy in Grafana or the file.

## Your own Pipelines

Replace the content of `project/`: the manifests under `manifests/`, the Pipelines under `pipelines/`, and one line for each in [`serve.yaml`](../../deploy/compose/project/serve.yaml). Each Pipeline needs a `schedule` or `interval_seconds`. A `schedule` is read in UTC, or in the Pipeline's `schedule_time_zone` ([schedules and time zones](cloud-run-scheduling.md#schedules-and-time-zones)). Give a secret as `env:NAME` and pass the variable in the `environment` of the `clyote` service. Check the project and start it again:

```sh
docker compose run --rm --no-deps clyote validate project /project/serve.yaml
docker compose restart clyote
```

The image has no shell ([a shell on top of the image](release-image.md#a-shell-on-top-of-the-image)).

## A local model (optional)

An [enrich](enrich.md#enrich-with-a-local-model-experimental) stage can use a model on the Compose network. Start the service and pull a model into its volume:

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

The service has not been run. It runs on the CPU as written; a GPU needs the settings of your container engine.

## What a job checks

The [Compose workflow](../../.github/workflows/compose.yml) builds the image of a commit and, on a GitHub-hosted runner, runs the services and the profile `grafana` with it, waits for the rows of two files, reads every panel through Grafana and checks what `clyote_reader` is refused. It does not run the published image, Ollama, Podman or a managed database.
