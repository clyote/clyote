#!/usr/bin/env python3
"""A stand-in for `clyote` that replays one recorded fixture.

`CLYOTE_FIXTURE` names the fixture file; `CLYOTE_FIXTURE_TRANSFORM` or `CLYOTE_FIXTURE_ENRICH`, when set,
names the one for `--step transform` or `--step enrich`. The script writes the fixture's stdout and stderr, appends
its argument list to the file `CLYOTE_ARGV_LOG` when that is set, and exits with the fixture's code.
"""

from __future__ import annotations

import json
import os
import sys


def main() -> int:
    args = sys.argv[1:]
    step = args[args.index("--step") + 1] if "--step" in args else ""
    path = os.environ.get(f"CLYOTE_FIXTURE_{step.upper()}") or os.environ["CLYOTE_FIXTURE"]
    fixture = json.load(open(path))
    log = os.environ.get("CLYOTE_ARGV_LOG")
    if log:
        with open(log, "a") as handle:
            handle.write(json.dumps(sys.argv[1:]) + "\n")
    sys.stdout.write(fixture["stdout"])
    sys.stderr.write(fixture["stderr"])
    return int(fixture["exit_code"])


if __name__ == "__main__":
    sys.exit(main())
