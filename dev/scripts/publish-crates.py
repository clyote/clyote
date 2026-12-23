#!/usr/bin/env python3
"""Publish the crates of the `clyote` command to crates.io, each after the ones it depends on.

    dev/scripts/publish-crates.py             # dry: show what a run would publish, and how long
    dev/scripts/publish-crates.py --execute   # publish with `cargo publish`, one crate at a time
    dev/scripts/publish-crates.py --list      # only the names, in publication order

A run can be stopped and started again: a version the registry already holds is skipped. When the
registry refuses a crate because too many were published in a short time, the script waits until the
time the registry names and tries the same crate again. The limits read on 2026-12-21: new crates, 5
at once and then 1 every 10 minutes; new versions of existing crates, 30 at once and then 1 a minute.

The first publication of a crate needs a token of its owner (`cargo login`, or
CARGO_REGISTRY_TOKEN); trusted publishing from CI can be set up only for a crate that exists.
The script reads no token itself. Exit status: 0 done, 1 a publication failed, 2 usage.
"""

import email.utils
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ROOT_PACKAGE = "clyote"
NEW_CRATE_BURST, NEW_CRATE_SECONDS = 5, 600
NEW_VERSION_BURST, NEW_VERSION_SECONDS = 30, 60


def cargo():
    return os.environ.get("CARGO", "cargo")


def publication_order(metadata):
    """(name, version) of `clyote` and every workspace crate it needs, dependencies first."""
    members = {
        package["name"]: package
        for package in metadata["packages"]
        if package["id"] in metadata["workspace_members"]
    }
    order, visiting, done = [], set(), set()

    def visit(name):
        if name in done:
            return
        if name in visiting:
            sys.exit(f"publish-crates: the dependencies of {name} form a cycle")
        visiting.add(name)
        needed = sorted(
            dependency["name"]
            for dependency in members[name]["dependencies"]
            # A dev-dependency names no version and is left out of the published manifest.
            if dependency["kind"] != "dev" and dependency["name"] in members
        )
        for dependency in needed:
            visit(dependency)
        visiting.discard(name)
        done.add(name)
        if members[name]["publish"] == []:
            sys.exit(f"publish-crates: {name} is needed by {ROOT_PACKAGE} and says `publish = false`")
        order.append((name, members[name]["version"]))

    visit(ROOT_PACKAGE)
    return order


def workspace_metadata():
    output = subprocess.run(
        [cargo(), "metadata", "--locked", "--no-deps", "--format-version", "1"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if output.returncode != 0:
        sys.exit(f"publish-crates: cargo metadata failed:\n{output.stderr}")
    return json.loads(output.stdout)


def index_path(name):
    """The path of a crate in the sparse index."""
    if len(name) <= 2:
        return f"{len(name)}/{name}"
    if len(name) == 3:
        return f"3/{name[0]}/{name}"
    return f"{name[:2]}/{name[2:4]}/{name}"


def published_versions(name):
    """The versions the registry holds, or None for a name it does not know."""
    base = os.environ.get("CLYOTE_INDEX_URL", "https://index.crates.io").rstrip("/")
    url = f"{base}/{index_path(name)}"
    request = urllib.request.Request(url, headers={"User-Agent": "clyote-publish-script"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            lines = response.read().decode("utf-8").splitlines()
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        sys.exit(f"publish-crates: {url}: {error}")
    except urllib.error.URLError as error:
        if isinstance(error.reason, FileNotFoundError):
            return None
        sys.exit(f"publish-crates: cannot read {url}: {error.reason}")
    return {json.loads(line)["vers"] for line in lines if line.strip()}


def estimate(new_crates, new_versions):
    """Seconds the registry's limits add to a run that starts with the full bursts."""
    return max(0, new_crates - NEW_CRATE_BURST) * NEW_CRATE_SECONDS + max(
        0, new_versions - NEW_VERSION_BURST
    ) * NEW_VERSION_SECONDS


def wait_seconds(message, is_new, now):
    """How long a refusal for too many publications asks to wait, or None for another error."""
    if "429" not in message and "too many" not in message.lower():
        return None
    found = re.search(r"try again after (.+?GMT)", message)
    if found:
        try:
            until = email.utils.parsedate_to_datetime(found.group(1)).timestamp()
            return max(0, until - now) + 5
        except (TypeError, ValueError):
            pass
    return NEW_CRATE_SECONDS if is_new else NEW_VERSION_SECONDS


def publish(name, is_new, run, sleep, now):
    """Publishes one crate, waiting out the registry's limit. Returns whether it is published."""
    while True:
        result = run(
            [cargo(), "publish", "--locked", "--package", name],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        print(result.stderr, end="", file=sys.stderr, flush=True)
        if result.returncode == 0:
            return True
        if re.search(r"already (uploaded|exists)", result.stderr):
            return True
        seconds = wait_seconds(result.stderr, is_new, now())
        if seconds is None:
            return False
        print(f"publish-crates: the registry asks to wait; {name} again in {int(seconds)} s", flush=True)
        sleep(seconds)


def main(arguments, run=subprocess.run, sleep=time.sleep, now=time.time):
    if arguments not in ([], ["--execute"], ["--list"]):
        print(__doc__, file=sys.stderr)
        return 2
    order = publication_order(workspace_metadata())
    if arguments == ["--list"]:
        for name, _ in order:
            print(name)
        return 0

    pending = []
    for name, version in order:
        versions = published_versions(name)
        if versions is not None and version in versions:
            print(f"{name} {version}: on the registry, skipped")
            continue
        pending.append((name, version, versions is None))
    new_crates = sum(1 for _, _, is_new in pending if is_new)
    hours = estimate(new_crates, len(pending) - new_crates) / 3600
    print(
        f"publish-crates: {len(pending)} of {len(order)} crates to publish, {new_crates} of them new names; "
        f"the registry's limits add about {hours:.1f} hours"
    )
    if arguments != ["--execute"]:
        for name, version, is_new in pending:
            print(f"would publish {name} {version}" + (" (new name)" if is_new else ""))
        print("publish-crates: dry run, nothing was published (--execute publishes)")
        return 0

    for position, (name, version, is_new) in enumerate(pending, 1):
        print(f"publish-crates: {position}/{len(pending)} {name} {version}", flush=True)
        if not publish(name, is_new, run, sleep, now):
            print(
                f"publish-crates: cargo publish failed for {name} {version}. Fix the cause and run again: "
                "the crates already published are skipped.",
                file=sys.stderr,
            )
            return 1
    print("publish-crates: every crate is published")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
