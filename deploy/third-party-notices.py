"""Emit the notices file, those of the statically linked DuckDB when DUCKDB_LIB_DIR holds them
(deploy/build-duckdb.sh), and those of the locked workspace graph."""
import json
import os
from pathlib import Path
import subprocess

metadata = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--locked", "--all-features", "--format-version", "1"]
))
print(Path("docs/compatibility/THIRD_PARTY_NOTICES.md").read_text())
duckdb = Path(os.environ.get("DUCKDB_LIB_DIR") or ".") / "NOTICES.duckdb"
if duckdb.is_file():
    print("\n" + duckdb.read_text(errors="replace"))
for package in sorted(metadata["packages"], key=lambda p: (p["name"], p["version"])):
    if package["source"] is None:
        continue
    root = Path(package["manifest_path"]).parent
    print(f"\n## {package['name']} {package['version']}")
    print(package["license"] or package["license_file"])
    if package["authors"]:
        print(", ".join(package["authors"]))
    print(f"https://crates.io/crates/{package['name']}/{package['version']}")
    notices = {
        path for path in root.rglob("*")
        if path.is_file() and path.name.lower().startswith(
            ("license", "licence", "copying", "copyright", "notice", "unlicense")
        ) and path.suffix.lower() in ("", ".txt", ".md", ".rst", ".mit", ".apache")
    }
    if package["license_file"]:
        notices.add(root / package["license_file"])
    for path in sorted(notices):
        print(f"\n{path.relative_to(root)}\n")
        print(path.read_text(errors="replace"))
