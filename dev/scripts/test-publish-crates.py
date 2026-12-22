#!/usr/bin/env python3
"""Tests dev/scripts/publish-crates.py with a registry index in a temporary directory and a fake
`cargo publish`. It publishes nothing and reaches no network; `cargo metadata` is the real one."""

import contextlib
import email.utils
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPT = Path(__file__).resolve().with_name("publish-crates.py")
spec = importlib.util.spec_from_file_location("publish_crates", SCRIPT)
publish_crates = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publish_crates)

FAILED = []


def check(name, condition, detail=""):
    print(("ok: " if condition else "FAILED: ") + name)
    if not condition:
        FAILED.append(name)
        print(detail, file=sys.stderr)


class Registry:
    """A sparse index on disk, and a `cargo publish` that writes into it."""

    def __init__(self, directory, versions):
        self.directory = Path(directory)
        self.versions = versions
        self.calls = []
        self.refusals = {}

    def add(self, name, version):
        path = self.directory / publish_crates.index_path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"name": name, "vers": version}) + "\n")

    def run(self, command, **_):
        assert command[1:4] == ["publish", "--locked", "--package"], command
        name = command[4]
        self.calls.append(name)
        if self.refusals.get(name):
            return subprocess.CompletedProcess(command, 101, "", self.refusals[name].pop(0))
        self.add(name, self.versions[name])
        return subprocess.CompletedProcess(command, 0, "", "")


def call(arguments, registry, sleeps=None, clock=1_000_000.0):
    output = io.StringIO()
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
        status = publish_crates.main(
            arguments,
            run=registry.run,
            sleep=(sleeps if sleeps is not None else []).append,
            now=lambda: clock,
        )
    return status, output.getvalue()


def main():
    metadata = publish_crates.workspace_metadata()
    order = publish_crates.publication_order(metadata)
    names = [name for name, _ in order]
    versions = dict(order)
    position = {name: index for index, name in enumerate(names)}
    dependencies = {
        package["name"]: [
            d["name"] for d in package["dependencies"] if d["kind"] != "dev" and d["name"] in position
        ]
        for package in metadata["packages"]
        if package["name"] in position
    }
    check(
        "every crate comes after what it depends on",
        all(position[d] < position[n] for n, needed in dependencies.items() for d in needed),
    )
    check("clyote is published last", names[-1] == "clyote", names[-3:])
    check(
        "index paths",
        [publish_crates.index_path(n) for n in ("a", "ab", "abc", "clyote")]
        == ["1/a", "2/ab", "3/a/abc", "cl/yo/clyote"],
    )

    with tempfile.TemporaryDirectory() as directory:
        os.environ["CLYOTE_INDEX_URL"] = Path(directory).as_uri()
        registry = Registry(directory, versions)
        # The first crate is there in this version, the second only in an older one.
        registry.add(names[0], versions[names[0]])
        registry.add(names[1], "0.0.1")

        status, output = call([], registry)
        check("a dry run publishes nothing", status == 0 and registry.calls == [], output)
        check(
            "a dry run counts new names and skips a published version",
            f"{len(names) - 1} of {len(names)} crates to publish, {len(names) - 2} of them new" in output
            and f"{names[0]} {versions[names[0]]}: on the registry, skipped" in output
            and f"would publish {names[1]} {versions[names[1]]}\n" in output,
            output,
        )

        sleeps = []
        later = email.utils.formatdate(1_000_600, usegmt=True)
        registry.refusals[names[2]] = [
            "error: status 429 Too Many Requests: You have published too many new crates in a short "
            f"period of time. Please try again after {later} or ask for a higher limit."
        ]
        registry.refusals[names[4]] = ["error: failed to verify package tarball"]
        status, output = call(["--execute"], registry, sleeps)
        check("a failure stops the run", status == 1, output)
        check("the limit is waited out until the time named", sleeps == [605], sleeps)
        check(
            "crates go in order, the refused one again",
            registry.calls == [names[1], names[2], names[2], names[3], names[4]],
            registry.calls,
        )

        registry.calls.clear()
        registry.refusals[names[5]] = ["error: crate version is already uploaded"]
        status, output = call(["--execute"], registry)
        check("a second run finishes", status == 0, output)
        check("and starts where the first one stopped", registry.calls == names[4:], registry.calls[:3])

        registry.calls.clear()
        registry.add(names[5], versions[names[5]])
        status, output = call(["--execute"], registry)
        check("a third run has nothing to publish", status == 0 and registry.calls == [], registry.calls)

    check("an unknown option is refused", publish_crates.main(["--nope"]) == 2)
    if FAILED:
        print(f"test-publish-crates: {len(FAILED)} failed", file=sys.stderr)
        return 1
    print("test-publish-crates: passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
