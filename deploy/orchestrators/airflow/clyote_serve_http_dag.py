# Example Apache Airflow / Cloud Composer DAG calling `clyote serve pipeline` (`POST /run`) on a private
# Cloud Run Service over HTTP.
# This is an example only. The hosted job `airflow` imports this DAG and does nothing more with it. No
# job runs its task, and it has not run against `clyote serve pipeline` or Cloud Composer.
#
# Auth & secret handling:
# - Behind Cloud Run IAM, the Google OIDC identity token travels in `Authorization: Bearer <id_token>`
#   and Cloud Run strips its signature before reaching the container. Therefore, send the Clyote serve
#   token in `X-Clyote-Token` (or `CLYOTE_SERVE_AUTH_HEADER`).
# - Read the serve token (>= 32 bytes of printable ASCII, no space or newline, generated with `openssl rand -base64 32 | tr -d '\n'`)
#   from an Airflow Connection password or Variable/Secrets backend, never hardcoded in DAG code.
#   Write it without a trailing newline (for
#   example `airflow variables set clyote_serve_auth_token "$(openssl rand -base64 32 | tr -d '\n')"`
#   or `printf '%s' "$TOKEN"` when seeding a secrets backend).
# - Pub/Sub push and Eventarc cannot send `X-Clyote-Token`, so `POST /pubsub` (and `clyote serve pipeline --rules`
#   `POST /commit`) cannot be reached by push subscriptions while the token is enabled.
#
# Answers of `POST /run` and what this task does (docs/operations/orchestrators.md, "Keys and
# retries"). The body is read before the status is judged, so a `502` keeps its `code`, `run_id`
# and `reused`:
# - `200`: succeeded (or a stored success: `reused: true`); the JSON goes to XCom. With
#   `windows_remaining: true` the run read a part and left the rest: the task logs a warning, and the
#   next DAG run goes on from there.
# - `503` `service_busy` and `502` with `code: pipeline_active`: nothing started. Wait (the
#   `Retry-After` header when present) and keep the SAME key.
# - `502` with any other code: the run failed, which is final for its key; the task fails and the
#   Airflow retry uses `-try-<n>`.
# - `400`, `401`: the request must change first; the task fails with `AirflowFailException`, which
#   Airflow does not retry (unverified, from memory of the Airflow API).
# - The key is `airflow-<dag_id, first 40 characters>-<run_id with + as p>[-try-<n>]`: stable on the
#   first try, numbered after a failure. Whether `ti.try_number` is 1 in the first try differs
#   between Airflow versions (unverified): render it for tries 1 and 2 before relying on it.

from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta
from typing import Any

import requests
from airflow.sdk import DAG, BaseHook, Variable, task
from airflow.sdk.exceptions import AirflowFailException
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2 import id_token

SERVICE_URL = "https://clyote-serve-example-project.a.run.app"
SERVE_AUTH_CONN_ID = "clyote_serve_auth"
REQUEST_TIMEOUT_SECONDS = 1800
BUSY_WAIT_SECONDS = 30.0
BUSY_ATTEMPTS = 5


def _load_serve_token() -> str:
    """Load the >= 32-byte serve token from an Airflow Connection password or Variable."""
    try:
        conn = BaseHook.get_connection(SERVE_AUTH_CONN_ID)
        if conn.password:
            return conn.password
    except Exception:
        pass
    token = Variable.get("clyote_serve_auth_token", default="")
    if not token:
        raise ValueError(
            "Missing serve token: store >= 32 random bytes in Airflow Connection "
            f"`{SERVE_AUTH_CONN_ID}` password or Variable `clyote_serve_auth_token`."
        )
    return token


with DAG(
    dag_id="clyote_serve_http_extract",
    description="Example DAG invoking `clyote serve pipeline` over HTTP (no job runs its task).",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=45),
    },
    tags=["clyote", "serve", "example"],
) as dag:

    @task
    def trigger_clyote_serve(**context: Any) -> dict[str, Any]:
        serve_token = _load_serve_token()
        identity_token = id_token.fetch_id_token(GoogleAuthRequest(), SERVICE_URL)
        run_id = str(context["run_id"]).replace("+", "p")
        idempotency_key = f"airflow-{context['dag'].dag_id[:40]}-{run_id}"
        try_number = context["ti"].try_number
        if try_number > 1:
            idempotency_key = f"{idempotency_key}-try-{try_number}"
        headers = {
            "Authorization": f"Bearer {identity_token}",
            "X-Clyote-Token": serve_token,
            "x-clyote-idempotency-key": idempotency_key,
        }
        for attempt in range(BUSY_ATTEMPTS):
            response = requests.post(
                f"{SERVICE_URL}/run",
                headers=headers,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            try:
                body = response.json()
            except ValueError:
                body = {}
            if not isinstance(body, dict):
                body = {}
            busy = response.status_code == 503 or (
                response.status_code == 502 and body.get("code") == "pipeline_active"
            )
            if not busy or attempt == BUSY_ATTEMPTS - 1:
                break
            try:
                wait = float(response.headers.get("Retry-After", ""))
            except ValueError:
                wait = BUSY_WAIT_SECONDS
            time.sleep(wait)
        if response.status_code in (400, 401):
            raise AirflowFailException(
                f"Serve refused the request (HTTP {response.status_code}): {body.get('code')}"
            )
        if response.status_code != 200:
            raise RuntimeError(
                f"Clyote run did not succeed (HTTP {response.status_code}, code={body.get('code')}, "
                f"run_id={body.get('run_id')}, reused={body.get('reused')})"
            )
        if body.get("windows_remaining"):
            logging.getLogger(__name__).warning("Work is left (windows_remaining): the next run goes on from there.")
        return body

    trigger_clyote_serve()
