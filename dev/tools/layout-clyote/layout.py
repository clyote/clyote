#!/usr/bin/env python3
"""The workspace directory layout of 0.3.0, as one reproducible transformation of a git work tree.

Run `python3 dev/tools/layout-clyote/layout.py` from anywhere inside a clean work tree. Standard library,
git and `cargo fmt` only; nothing is compiled. The steps, in order:

  1. content: every tracked text file that is not frozen is rewritten in two passes. First, a relative
     path (`../core`, `../../x`) whose meaning the move changes is recomputed: it is resolved from the
     directory of the file (and, for Rust, from the root of the crate, where `CARGO_MANIFEST_DIR` points),
     its source and target are moved, and the path between them is written again. Second, every path from
     the repository root that lies under a moved directory gets its new prefix;
  2. moves: `git mv` of each directory of MOVES;
  3. `cargo fmt --all`, because a longer or shorter path can change how a line wraps;
  4. a report: the relative paths that were recomputed, and any old path still spelled outside the frozen
     files.

Frozen files keep their text: the release history, the dated records, the released schema snapshots, the
published versions of the sources and the rename tool. In the dated records only the targets of markdown
links follow a move, so that the links keep working.

The run is idempotent: on a moved tree it changes nothing. A second worker reproduces the commit by running
this script on the commit before it and comparing `git write-tree`.
"""

import posixpath
import re
import subprocess
import sys

# (old directory, new directory), from the repository root. `enrich/cli` is moved before the examples that
# go inside it.
MOVES = [
    ("clyote/core", "core/core"),
    ("clyote/cli", "cli/extract"),
    ("clyote/ops", "cli/ops"),
    ("clyote/mcp", "cli/mcp"),
    ("transform/cli", "cli/transform"),
    ("transform/engine", "engine/transform"),
    ("enrich/cli", "cli/enrich"),
    ("enrich/engine", "engine/enrich"),
    ("enrich/examples", "cli/enrich/examples"),
    ("common/runtime", "core/runtime"),
    ("common/destinations", "core/destinations"),
    ("common/http", "core/http"),
    ("common/formats", "core/formats"),
    ("common/object-store", "core/object-store"),
]

# Never rewritten.
FROZEN = [
    re.compile(r"^CHANGELOG\.md$"),
    re.compile(r"(^|/)tests/golden/schema-snapshot/"),
    re.compile(r"^sources/[^/]+/\d+\.\d+\.\d+/"),
    re.compile(r"^dev/tools/rename-clyote/"),
    re.compile(r"^dev/tools/layout-clyote/"),
    re.compile(r"(^|/)Cargo\.lock$"),
]

# Dated records: only the targets of their markdown links follow the move.
LINKS_ONLY = [
    re.compile(r"^docs/decisions/"),
    re.compile(r"^docs/architecture/.*-\d{4}-\d{2}-\d{2}\.md$"),
    re.compile(r"^docs/architecture/(conditional-get|idle-run|run-index)-note\.md$"),
]

SEGMENT_START = r"(?<![A-Za-z0-9_.\-])"
SEGMENT_END = r"(?![A-Za-z0-9_\-])"

# A new path is matched too, and left as it is: `cli/enrich/examples` contains `enrich/examples`.
ROOT_PATH = re.compile(
    SEGMENT_START
    + "(?:(?P<new>"
    + "|".join(re.escape(new) for _, new in sorted(MOVES, key=lambda m: -len(m[1])))
    + ")|(?P<old>"
    + "|".join(re.escape(old) for old, _ in sorted(MOVES, key=lambda m: -len(m[0])))
    + "))"
    + SEGMENT_END
)
RELATIVE = re.compile(SEGMENT_START + r"(?:(?:\.\./|\./)+[A-Za-z0-9_.\-/]*|\.\./\.\.|\.\.(?![A-Za-z0-9_./\-]))")
LINK = re.compile(r"(\]\()([^)\s]+)(\))")


def git(*args):
    return subprocess.check_output(["git", *args], text=True)


def moved(path):
    """The path after the move; a path outside every moved directory stays."""
    for old, new in sorted(MOVES, key=lambda m: -len(m[0])):
        if path == old or path.startswith(old + "/"):
            return new + path[len(old):]
    return path


def join(base, relative):
    """`relative` from `base`, both inside the repository; `None` when it leaves it."""
    path = posixpath.normpath(posixpath.join(base or ".", relative))
    if path == "..":
        return None
    if path.startswith("../"):
        return None
    return "" if path == "." else path


class Tree:
    def __init__(self):
        self.files = [path for path in git("ls-files", "-z").split("\0") if path]
        self.paths = set(self.files)
        directories = set()
        for path in self.files:
            parent = posixpath.dirname(path)
            while parent:
                directories.add(parent)
                parent = posixpath.dirname(parent)
        # A directory that only held moved directories is gone afterwards: no path can point at it.
        staying = set()
        for path in self.files:
            if moved(path) == path:
                parent = posixpath.dirname(path)
                while parent:
                    staying.add(parent)
                    parent = posixpath.dirname(parent)
        self.targets = self.paths | {d for d in directories if d in staying or moved(d) != d} | {""}
        self.crates = sorted(
            (posixpath.dirname(p) for p in self.files if posixpath.basename(p) == "Cargo.toml" and "/" in p),
            key=len,
            reverse=True,
        )

    def crate_of(self, path):
        for crate in self.crates:
            if path.startswith(crate + "/"):
                return crate
        return None


def recompute(token, base, tree):
    """The new spelling of `token` read from `base`, or `None` when it names nothing there."""
    body = token
    while body.endswith(".") and not body.endswith(".."):
        body = body[:-1]
    tail = token[len(body):]
    target = join(base, body)
    if target is None or target not in tree.targets:
        return None
    before = posixpath.relpath(target or ".", base or ".")
    after = posixpath.relpath(moved(target) or ".", moved(base) or ".")
    if before == after:
        return token
    if body.startswith("./") and not after.startswith("."):
        after = "./" + after
    if body.endswith("/"):
        after += "/"
    return after + tail


def rewrite_relative(path, text, tree, report):
    directory = posixpath.dirname(path)
    crate = tree.crate_of(path) if path.endswith(".rs") else None
    lines = text.split("\n")
    for number, line in enumerate(lines):

        def replace(match):
            token = match.group(0)
            start = match.start()
            # `a/../b` is one path, not a relative path of its own; `"/../b"` is appended to a root.
            if start and line[start - 1] == "/" and not (start > 1 and line[start - 2] in "\"'"):
                return token
            found = {}
            from_directory = recompute(token, directory, tree)
            if from_directory is not None:
                found["file"] = from_directory
            if crate is not None and crate != directory:
                from_crate = recompute(token, crate, tree)
                if from_crate is not None:
                    found["crate"] = from_crate
            if not found:
                return token
            choice = next(iter(found.values()))
            if len(set(found.values())) > 1:
                context = "\n".join(lines[max(0, number - 3): number + 1])
                if "CARGO_MANIFEST_DIR" in context:
                    choice = found["crate"]
                elif re.search(r"include(_str|_bytes)?!|#\[path", context):
                    choice = found["file"]
                else:
                    report.append(f"AMBIGUOUS {path}:{number + 1}: {token} -> {found}")
                    return token
            if choice != token:
                report.append(f"relative {path}:{number + 1}: {token} -> {choice}")
            return choice

        lines[number] = RELATIVE.sub(replace, line)
    return "\n".join(lines)


def rewrite_root(text):
    def replace(match):
        if match.group("new"):
            return match.group("new")
        return moved(match.group("old"))

    return ROOT_PATH.sub(replace, text)


def rewrite_links(path, text, tree, report):
    def replace(match):
        target, mark, anchor = match.group(2).partition("#")
        if not target or "://" in target:
            return match.group(0)
        new = recompute(target, posixpath.dirname(path), tree)
        if new is None or new == target:
            return match.group(0)
        report.append(f"link {path}: {target} -> {new}")
        return match.group(1) + new + mark + anchor + match.group(3)

    return LINK.sub(replace, text)


def main():
    root = git("rev-parse", "--show-toplevel").strip()
    import os

    os.chdir(root)
    if git("status", "--porcelain", "--untracked-files=no").strip():
        sys.exit("layout.py: the work tree has changes; commit them first")
    tree = Tree()
    report = []
    rewritten = {}
    for path in tree.files:
        if any(rule.search(path) for rule in FROZEN):
            continue
        with open(path, "rb") as handle:
            data = handle.read()
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            continue
        if "\0" in text:
            continue
        if any(rule.search(path) for rule in LINKS_ONLY):
            new = rewrite_links(path, text, tree, report)
        elif path == "Cargo.toml" or path.endswith(".rs") or path.endswith("Cargo.toml") or path.endswith(".md"):
            new = rewrite_root(rewrite_relative(path, text, tree, report))
        else:
            new = rewrite_root(text)
        if new != text:
            rewritten[path] = new.encode("utf-8")

    for path, data in rewritten.items():
        with open(path, "wb") as handle:
            handle.write(data)

    for old, new in MOVES:
        if not any(path.startswith(old + "/") for path in tree.files):
            continue
        os.makedirs(posixpath.dirname(new), exist_ok=True)
        subprocess.check_call(["git", "mv", old, new])
    subprocess.check_call(["git", "add", "-u"])
    subprocess.check_call(["cargo", "fmt", "--all"])
    subprocess.check_call(["git", "add", "-u"])

    for line in report:
        print(line)
    leftovers = 0
    for path in git("ls-files", "-z").split("\0"):
        if not path or any(rule.search(path) for rule in FROZEN + LINKS_ONLY):
            continue
        with open(path, "rb") as handle:
            text = handle.read().decode("utf-8", errors="replace")
        for match in ROOT_PATH.finditer(text):
            if match.group("old"):
                leftovers += 1
                print(f"LEFTOVER {path}: {match.group('old')}")
    print(f"{len(rewritten)} files rewritten, {leftovers} old paths left")


if __name__ == "__main__":
    main()
