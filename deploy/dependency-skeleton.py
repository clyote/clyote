"""Write the workspace with every program left out: the manifests, the lock file, the toolchain file
and an empty program at every target path. `deploy/Dockerfile` builds it first, so the layer that
compiles the dependencies changes only when a manifest, the lock file or a target changes.

    python3 deploy/dependency-skeleton.py <output-directory>

Run at the repository root.
"""
import json
from pathlib import Path
import shutil
import subprocess
import sys

root = Path.cwd().resolve()
out = Path(sys.argv[1])
metadata = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"]
))


def place(path):
    target = out / Path(path).resolve().relative_to(root)
    target.parent.mkdir(parents=True, exist_ok=True)
    return target


for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
             "deploy/build-binaries.sh", "deploy/release-binaries.txt"):
    shutil.copy(name, place(name))
for package in metadata["packages"]:
    shutil.copy(package["manifest_path"], place(package["manifest_path"]))
    for target in package["targets"]:
        place(target["src_path"]).write_text("fn main() {}\n")
