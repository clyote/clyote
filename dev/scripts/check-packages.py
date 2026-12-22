#!/usr/bin/env python3
"""Run `cargo package` for `clyote` and every crate it needs, and list the ones that fail.

    dev/scripts/check-packages.py

Cargo packages the whole set at once, each crate built from its own tarball against the tarballs of
the ones before it, so a file left outside a crate or a dependency without a version fails here. That
call stops at the first failure; when it does, each crate is packaged again with only what it needs,
and the ones that need a failed crate are named as not checked. Nothing is published.

It compiles, so it runs in CI (`.github/workflows/packages.yml`).
"""

import importlib.util
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("publish_crates", Path(__file__).with_name("publish-crates.py"))
publish_crates = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publish_crates)


def package(names):
    command = [publish_crates.cargo(), "package", "--locked"]
    for name in names:
        command += ["--package", name]
    return subprocess.run(command, cwd=ROOT).returncode == 0


def main():
    metadata = publish_crates.workspace_metadata()
    order = [name for name, _ in publish_crates.publication_order(metadata)]
    members = {package_["name"]: package_ for package_ in metadata["packages"]}
    needs = {}
    for name in order:  # dependencies come first, so their sets are complete
        needs[name] = set()
        for dependency in members[name]["dependencies"]:
            other = dependency["name"]
            if dependency["kind"] != "dev" and other in needs:
                needs[name] |= {other} | needs[other]
    print(f"check-packages: {len(order)} crates", flush=True)
    if package(order):
        for tarball in sorted((ROOT / "target/package").glob("*.crate")):
            print(f"{tarball.stat().st_size / 1024:8.0f} KiB  {tarball.name}")
        print(f"check-packages: all {len(order)} crates package")
        return 0
    failed, blocked = [], []
    for name in order:
        if needs[name] & (set(failed) | set(blocked)):
            blocked.append(name)
            continue
        print(f"check-packages: {name} alone", flush=True)
        if not package([dependency for dependency in order if dependency in needs[name]] + [name]):
            failed.append(name)
    print(f"check-packages: fails: {', '.join(failed) or 'none alone, only the whole set'}")
    if blocked:
        print(f"check-packages: not checked, they need one of those: {', '.join(blocked)}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
