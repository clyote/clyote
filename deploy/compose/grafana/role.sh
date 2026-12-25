#!/usr/bin/env bash
# Creates, or updates, the role `clyote_reader` that Grafana connects as: it reads the views of the
# runs and nothing else. It runs in the `grafana-role` service, which has `psql`.
set -euo pipefail

views="SELECT count(*) FROM pg_views WHERE schemaname = 'public' AND viewname IN ('clyote_control_runs', 'clyote_control_run_streams')"
# Clyote makes the views in a run, so the first one of a new database has to come first.
deadline=$((SECONDS + 300))
until [ "$(psql -X -tAc "$views")" = 2 ]; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "The views clyote_control_runs and clyote_control_run_streams do not exist. Clyote 0.4.1 or later makes them in a run: check the image and read \`docker compose logs clyote\`." >&2
    exit 1
  fi
  sleep 5
done

# psql puts the password into the statement itself, quoted: it is on no command line.
psql -X -v ON_ERROR_STOP=1 <<'SQL'
\getenv password GRAFANA_DB_PASSWORD
SELECT 'CREATE ROLE clyote_reader LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'clyote_reader') \gexec
ALTER ROLE clyote_reader WITH LOGIN PASSWORD :'password';
ALTER ROLE clyote_reader SET default_transaction_read_only = on;
GRANT USAGE ON SCHEMA public TO clyote_reader;
GRANT SELECT ON public.clyote_control_runs, public.clyote_control_run_streams TO clyote_reader;
SQL
