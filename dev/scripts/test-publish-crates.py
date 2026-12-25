#!/usr/bin/env python3
"""Tests dev/scripts/publish-crates.py with a registry in a temporary directory and a fake `cargo
publish`. It publishes nothing and reaches no network; `cargo metadata` is the real one, and so is
`git` on a repository made for the test."""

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


OURS = ["release-owner"]


class Registry:
    """A sparse index and the owners of each crate on disk, a `cargo publish` that writes into
    them, and a `git` that reports the release tag checked out and nothing changed."""

    def __init__(self, directory, versions):
        self.directory = Path(directory)
        self.versions = versions
        self.calls = []
        self.refusals = {}
        self.changed = ""

    def own(self, name, logins):
        path = self.directory / "api/v1/crates" / name / "owners"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"users": [{"login": login} for login in logins]}), encoding="utf-8")

    def add(self, name, version, logins=OURS):
        self.own(name, logins)
        path = self.directory / publish_crates.index_path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"name": name, "vers": version}) + "\n")

    def run(self, command, **_):
        if command[0] == "git":
            out = self.changed if command[1] == "status" else "0123\n"
            return subprocess.CompletedProcess(command, 0, out, "")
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


def refusal(function, *arguments, **named):
    """What `function` stops the script with, or "" when it returns."""
    try:
        function(*arguments, **named)
    except SystemExit as stop:
        return str(stop.code)
    return ""


def checks_the_release_commit(directory):
    def git(*arguments):
        settings = ["user.name=Test", "user.email=test@example.invalid", "commit.gpgsign=false", "tag.gpgsign=false"]
        options = [word for setting in settings for word in ("-c", setting)]
        subprocess.run(["git", *options, *arguments], cwd=directory, check=True, capture_output=True)

    def stopped():
        return refusal(publish_crates.check_release_commit, "1.2.3", subprocess.run, root=directory)

    file = Path(directory) / "file"
    file.write_text("released\n", encoding="utf-8")
    git("init", "--quiet")
    git("add", "file")
    git("commit", "--quiet", "-m", "release")
    check("a commit with no tag is refused", "not the commit of the tag v1.2.3" in stopped(), stopped())
    git("tag", "v1.2.3")
    check("the tagged commit with a clean tree passes", stopped() == "", stopped())
    file.write_text("changed\n", encoding="utf-8")
    check("a changed file is refused", "not clean" in stopped() and "file" in stopped(), stopped())
    git("checkout", "--quiet", "file")
    (file.parent / "extra").write_text("new\n", encoding="utf-8")
    check("an untracked file is refused", "extra" in stopped(), stopped())
    git("add", "extra")
    git("commit", "--quiet", "-m", "after the release")
    check("a commit after the tag is refused", "not the commit of the tag v1.2.3" in stopped(), stopped())


def checks_the_owners(names, versions):
    with tempfile.TemporaryDirectory() as directory:
        os.environ["CLYOTE_INDEX_URL"] = os.environ["CLYOTE_API_URL"] = Path(directory).as_uri()
        registry = Registry(directory, versions)
        registry.own("clyote", OURS)
        registry.add(names[0], versions[names[0]], ["somebody-else"])
        for arguments in ([], ["--execute"]):
            said = refusal(call, arguments, registry)
            check(
                f"a version under other owners stops the run {arguments}",
                names[0] in said and "somebody-else" in said and registry.calls == [],
                said,
            )

        registry.add(names[0], versions[names[0]], [*OURS, "somebody-else"])
        said = refusal(call, ["--execute"], registry)
        check("one owner more is other owners", "somebody-else" in said and registry.calls == [], said)

    with tempfile.TemporaryDirectory() as directory:
        os.environ["CLYOTE_INDEX_URL"] = os.environ["CLYOTE_API_URL"] = Path(directory).as_uri()
        registry = Registry(directory, versions)
        registry.own("clyote", OURS)
        registry.own(names[0], ["somebody-else"])
        registry.refusals[names[0]] = [f"error: crate {names[0]}@{versions[names[0]]} already exists on crates.io index"]
        said = refusal(call, ["--execute"], registry)
        check(
            "a name that already exists under other owners stops the run",
            "somebody-else" in said and registry.calls == [names[0]],
            said,
        )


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
        os.environ["CLYOTE_INDEX_URL"] = os.environ["CLYOTE_API_URL"] = Path(directory).as_uri()
        registry = Registry(directory, versions)
        registry.own("clyote", OURS)
        # The first crate is there in this version, the second only in an older one.
        registry.add(names[0], versions[names[0]])
        registry.add(names[1], "0.0.1")

        registry.changed = " M Cargo.toml\n"
        said = refusal(call, ["--execute"], registry)
        check("an unclean tree publishes nothing", "not clean" in said and registry.calls == [], said)
        registry.changed = ""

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
        # A wait of one second goes before each read of the owners of a crate.
        check("the limit is waited out until the time named", [s for s in sleeps if s != 1] == [605], sleeps)
        check(
            "crates go in order, the refused one again",
            registry.calls == [names[1], names[2], names[2], names[3], names[4]],
            registry.calls,
        )

        registry.calls.clear()
        registry.own(names[5], OURS)
        registry.refusals[names[5]] = ["error: crate version is already uploaded"]
        status, output = call(["--execute"], registry)
        check("a second run finishes", status == 0, output)
        check("and starts where the first one stopped", registry.calls == names[4:], registry.calls[:3])

        registry.calls.clear()
        registry.add(names[5], versions[names[5]])
        status, output = call(["--execute"], registry)
        check("a third run has nothing to publish", status == 0 and registry.calls == [], registry.calls)

    with tempfile.TemporaryDirectory() as directory:
        checks_the_release_commit(directory)
    checks_the_owners(names, versions)
    check("an unknown option is refused", publish_crates.main(["--nope"]) == 2)
    if FAILED:
        print(f"test-publish-crates: {len(FAILED)} failed", file=sys.stderr)
        return 1
    print("test-publish-crates: passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
