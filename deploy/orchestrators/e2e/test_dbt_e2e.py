"""The dbt example of `deploy/orchestrators/dbt/` against the real `clyote`: load, export, build, and again.

Run only by `.github/workflows/orchestrators.yml`, which builds `clyote` with the default features (the
published executable), sets `CLYOTE_E2E_BIN` and installs `requirements-dbt.txt`; without them the test
fails on purpose. The project,
its Pipeline and its models are the example's, copied to a temporary folder. Two things are replaced: the
manifest reads a file served on the loopback address instead of the example address, and the Pipeline gets the `network`
block that allows that one plain HTTP host.
"""

from __future__ import annotations

import functools
import http.server
import json
import os
import shutil
import subprocess
import sys
import threading
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))

from fixture_server import Handler  # noqa: E402

MANIFEST = """\
api_version: clyote/v1
kind: manifest
id: shop
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties: {{}}
base_url: http://{host}/
auth:
  type: none
streams:
  - name: orders
    path: orders.json
    method: GET
    records_path:
      - data
    schema:
      type: object
      properties:
        id:
          type: integer
        total:
          type: number
        status:
          type: string
        created_at:
          type: string
          format: date-time
      required:
        - id
        - total
        - status
        - created_at
"""

SOURCE_LINE = "    manifest: shop\n"
NETWORK = """\
    network:
      insecure_http_hosts:
        - {host}
      allow_hosts:
        - 127.0.0.1
"""


@pytest.fixture()
def source(tmp_path: Path):
    folder = tmp_path / "source"
    folder.mkdir()
    handler = functools.partial(Handler, directory=str(folder))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def serve(*ids: int) -> str:
        orders = [
            {"id": order, "total": 10.5, "status": "paid", "created_at": "2026-10-01T12:00:00Z"}
            for order in ids
        ]
        (folder / "orders.json").write_text(json.dumps({"data": orders}))
        return f"127.0.0.1:{server.server_address[1]}"

    yield serve
    server.shutdown()


def _project(tmp_path: Path, host: str) -> Path:
    project = tmp_path / "dbt"
    shutil.copytree(ROOT / "dbt", project, ignore=shutil.ignore_patterns("control", "data", "export", "warehouse.duckdb*", "target", "logs"))
    (project / "manifests" / "shop" / "manifest.yaml").write_text(MANIFEST.format(host=host))
    pipeline = project / "pipelines" / "orders" / "pipeline.yaml"
    text = pipeline.read_text()
    assert text.count(SOURCE_LINE) == 1, "the line of the source manifest"
    pipeline.write_text(text.replace(SOURCE_LINE, SOURCE_LINE + NETWORK.format(host=host), 1))
    return project


def _run(project: Path, *command: str) -> str:
    environment = {**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    done = subprocess.run(command, cwd=project, env=environment, capture_output=True, text=True, timeout=300)
    assert done.returncode == 0, f"{command}\n{done.stdout[-4000:]}\n{done.stderr[-4000:]}"
    return done.stdout


def _load_and_export(project: Path) -> None:
    """The first two commands of the example's README. `export` writes no file over an earlier one."""
    binary = os.environ["CLYOTE_E2E_BIN"]
    _run(project, binary, "run", "pipeline", "pipelines/orders/pipeline.yaml", "--json")
    shutil.rmtree(project / "export", ignore_errors=True)
    _run(project, binary, "export", "pipeline", "pipelines/orders/pipeline.yaml", "--out", "export")


def _counts(project: Path) -> tuple[int, int]:
    with duckdb.connect(str(project / "warehouse.duckdb"), read_only=True) as connection:
        return tuple(
            connection.execute(query).fetchone()[0]
            for query in (
                "SELECT count(*) FROM stg_orders",
                "SELECT sum(orders) FROM orders_by_day",
            )
        )


def test_dbt_builds_on_what_clyote_loads_and_again_after_a_second_load(tmp_path: Path, source) -> None:
    host = source(1, 2, 3)
    project = _project(tmp_path, host)
    # The `dbt` beside this interpreter.
    dbt = str(Path(sys.executable).parent / "dbt")

    _load_and_export(project)
    assert [path.name for path in (project / "export" / "orders").iterdir()] == ["part-00000000.parquet"]
    _run(project, dbt, "--warn-error", "build")
    _run(project, dbt, "source", "freshness")
    assert _counts(project) == (3, 3)

    # The second load replaces what is committed, so the export holds the four rows and not seven.
    source(1, 2, 3, 4)
    _load_and_export(project)
    _run(project, dbt, "--warn-error", "build")
    assert _counts(project) == (4, 4)
