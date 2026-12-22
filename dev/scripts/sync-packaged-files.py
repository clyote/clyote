#!/usr/bin/env python3
"""Copy into each published crate the files it compiles in from outside its own directory.

    dev/scripts/sync-packaged-files.py            # write the copies
    dev/scripts/sync-packaged-files.py --check    # list the copies that differ, and fail

A published crate holds only its own directory, so `<crate>/packaged/<path>` is a copy of `<path>` of
the repository and the crate reads the copy. The repository's file is the one to edit; a test of
`cli/extract` runs `--check`.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def repository(pattern):
    found = sorted(path.relative_to(ROOT).as_posix() for path in ROOT.glob(pattern) if path.is_file())
    if not found:
        sys.exit(f"sync-packaged-files: no file matches {pattern}")
    return found


def allowlisted_manifests():
    """The source manifests the binary ships (cli/extract/build.rs)."""
    allowlist = ROOT / "sources/image-manifest-allowlist.sha256"
    return [
        line.split()[1]
        for line in allowlist.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]


def copies():
    """For each crate directory, the files of the repository it compiles in."""
    return {
        # src/native_manifest.rs, src/diagnostic_registry.rs and build.rs.
        "core/core": [
            "engine/enrich/registry/diagnostics.tsv",
            "schemas/clyote-manifest.schema.json",
            *repository("destinations/*/manifest.yaml"),
        ],
        # build.rs.
        "cli/extract": [
            "sources/image-manifest-allowlist.sha256",
            "sources/index.json",
            *allowlisted_manifests(),
            *repository("schemas/*.schema.json"),
            # src/commands/source.rs: the manifest of each source type the binary reads.
            *[
                f"sources/{name}/manifest.yaml"
                for name in ("bigquery", "duckdb", "files", "mssql", "mysql", "postgres", "sheets")
            ],
        ],
        # src/resources.rs.
        "cli/mcp": [
            "docs/operations/create-a-manifest.md",
            "docs/reference/clyote-manifest.md",
            "docs/reference/glossary.md",
            "schemas/clyote-manifest.schema.json",
            "schemas/clyote-pipeline.schema.json",
        ],
    }


def main(arguments):
    if arguments not in ([], ["--check"]):
        print(__doc__, file=sys.stderr)
        return 2
    check = bool(arguments)
    wrong = []
    for crate, files in copies().items():
        directory = ROOT / crate / "packaged"
        wanted = {directory / name: ROOT / name for name in files}
        present = {path for path in directory.rglob("*") if path.is_file()} if directory.is_dir() else set()
        for copy, source in sorted(wanted.items()):
            data = source.read_bytes()
            if copy in present and copy.read_bytes() == data:
                continue
            wrong.append(f"{copy.relative_to(ROOT)} differs from {source.relative_to(ROOT)}")
            if not check:
                copy.parent.mkdir(parents=True, exist_ok=True)
                copy.write_bytes(data)
        for extra in sorted(present - set(wanted)):
            wrong.append(f"{extra.relative_to(ROOT)} is a copy of no file the crate reads")
            if not check:
                extra.unlink()
    if check and wrong:
        for line in wrong:
            print(line, file=sys.stderr)
        print("sync-packaged-files: run dev/scripts/sync-packaged-files.py", file=sys.stderr)
        return 1
    if not check:
        print(f"sync-packaged-files: {len(wrong)} files changed")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
