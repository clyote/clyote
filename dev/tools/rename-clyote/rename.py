#!/usr/bin/env python3
"""The Runnel -> Clyote rename, as one reproducible transformation of a git work tree.

Run through `rename.sh` from the root of a clean work tree. Standard library only. The steps, in order:

  1. paths: every tracked path that spells the old name moves (`git mv`), directories included;
  2. content: every tracked text file is rewritten by the ordered rules in RULES, except the files and
     spans that PROTECT.txt keeps;
  3. Cargo.lock files: package names are renamed and the package order and every `dependencies` list
     are re-sorted the way cargo sorts them;
  4. the diagnostic registries (TSV rows sorted by code) and the generated reference page
     (`docs/reference/diagnostics.md`, rows sorted by code inside each family);
  5. plain-file digests: a 64-hex token that is the SHA-256 of a tracked file as it was before this run
     becomes the SHA-256 of that file as it is now (`SHA256SUMS`, the manifest allowlist, `sources/index.json`,
     fixtures that pin a manifest digest);
  6. a leftover scan: no tracked path or text outside PROTECT.txt may spell the old name any more.

Every rule is length-preserving on the spellings (`runnel`/`clyote`, `RNL-`/`CLY-`, ...), so column widths, help
wraps and identifier limits stay valid. The run is idempotent: on a renamed tree it changes nothing.

Digests of anything that is not a tracked file (hashes of documents, hash seeds, golden digests) are NOT touched
here: the tests that pin them are listed by the author of the rename for the first hosted run.
"""
import hashlib
import os
import re
import subprocess
import sys

SELF_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT = subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True, cwd=SELF_DIR).strip()
os.chdir(ROOT)
SELF_PREFIX = os.path.relpath(SELF_DIR, ROOT).replace(os.sep, "/") + "/"

# Spellings are built from pieces so that this file is the only place that has to be allowed to name them.
OLD = "run" + "nel"
NEW = "cly" + "ote"

# --------------------------------------------------------------------------------------------------
# The ordered rules, most specific first. Each is (name, compiled pattern, replacement).
# --------------------------------------------------------------------------------------------------
RULES = [
    # Where the code lives and where the image is published (the image name is pinned, not derived).
    ("raw-url", re.compile(r"raw\.githubusercontent\.com/juniorverli/" + OLD + r"/"), "raw.githubusercontent.com/clyote/clyote-cli/"),
    ("repo-url", re.compile(r"github\.com/juniorverli/" + OLD), "github.com/clyote/clyote-cli"),
    ("image", re.compile(r"ghcr\.io/juniorverli/" + OLD), "ghcr.io/clyote/clyote"),
    ("image-repository", re.compile(r"juniorverli/" + OLD), "clyote/clyote"),
    # Diagnostic codes and the former short prefix (`RNL`).
    ("code", re.compile(r"RNL-"), "CLY-"),
    ("former-prefix-upper", re.compile(r"RNL_"), "CLY_"),
    ("former-prefix-lower", re.compile(r"rnl([-_])"), r"cly\1"),
    # The product word, in the three cases the tree uses. `_runnel_`, `RUNNEL_`, `runnel/v1`, `x-runnel-`,
    # `runnel.`, `runnel-view`, `min_runnel` and the hash seeds are all this one substring.
    ("upper", re.compile(OLD.upper()), NEW.upper()),
    ("title", re.compile(OLD.capitalize()), NEW.capitalize()),
    ("lower", re.compile(OLD), NEW),
]

# Spans of the old repository that are history, kept in every file (tags and runs live only there).
GLOBAL_SPANS = [
    re.compile(r"https://github\.com/juniorverli/" + OLD + r"/(?:actions/runs/\d+|releases/tag/v0\.1\.[0-9A-Za-z.\-]*|compare/[^\s)\]>\"'`]*|commit/[0-9a-f]+)"),
]

LEFTOVER = re.compile(OLD + r"|RNL[-_]|rnl[-_]", re.IGNORECASE)


def rename_text(text):
    """The rules on a string that is not a file's content (a path, a package name)."""
    for _, pattern, replacement in RULES[4:]:
        text = pattern.sub(replacement, text)
    return text


class Protect:
    def __init__(self, path):
        self.keep = []       # content untouched
        self.links = []      # content untouched except the targets of markdown links
        self.keepname = []   # file names below the prefix keep their spelling
        self.spans = []      # (file or "*", regex)
        with open(path, encoding="utf-8") as handle:
            for number, raw in enumerate(handle, 1):
                line = raw.rstrip("\n")
                if not line.strip() or line.startswith("#"):
                    continue
                body, sep, reason = line.rpartition(" | ")
                if not sep or not reason.strip():
                    raise SystemExit(f"PROTECT.txt:{number}: every entry needs ` | <reason>`")
                kind, _, argument = body.strip().partition(" ")
                argument = argument.strip()
                if kind == "keep":
                    self.keep.append(argument)
                elif kind == "links":
                    self.links.append(argument)
                elif kind == "keepname":
                    self.keepname.append(argument)
                elif kind == "span":
                    target, _, regex = argument.partition(" :: ")
                    self.spans.append((target.strip(), re.compile(regex)))
                else:
                    raise SystemExit(f"PROTECT.txt:{number}: unknown kind `{kind}`")

    @staticmethod
    def _prefix_length(entry, path):
        """How much of `path` the entry covers, whether the tree still has the old spelling or already the new one."""
        for spelling in (entry, rename_text(entry)):
            if entry.endswith("/"):
                if path.startswith(spelling):
                    return len(spelling)
            elif path == spelling:
                return len(spelling)
        return None

    @staticmethod
    def _matches(entry, path):
        return Protect._prefix_length(entry, path) is not None

    def mode(self, old_path):
        if any(self._matches(entry, old_path) for entry in self.keep):
            return "keep"
        if any(self._matches(entry, old_path) for entry in self.links):
            return "links"
        return "all"

    def new_path(self, old_path):
        for entry in self.keepname:
            length = self._prefix_length(entry, old_path)
            if length is not None:
                return rename_text(entry) + old_path[length:] if entry.endswith("/") else old_path
        return rename_text(old_path)

    def spans_for(self, old_path):
        found = list(GLOBAL_SPANS)
        found.extend(regex for target, regex in self.spans if target == "*" or self._matches(target, old_path))
        return found


def git(*args, check=True):
    return subprocess.run(["git", *args], check=check, text=True, capture_output=True).stdout


def tracked():
    return [p for p in git("ls-files", "-z").split("\0") if p]


def read_text(path):
    with open(path, "rb") as handle:
        data = handle.read()
    if b"\0" in data:
        return None
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


def write_text(path, text):
    with open(path, "wb") as handle:
        handle.write(text.encode("utf-8"))


def mask(text, spans):
    saved = []

    def keep(match):
        saved.append(match.group(0))
        return f"\0{len(saved) - 1}\0"

    for span in spans:
        text = span.sub(keep, text)
    return text, saved


def unmask(text, saved):
    # Spans may nest inside later spans' placeholders only through the replacement order, which is not the case:
    # each placeholder is restored once.
    return re.sub(r"\0(\d+)\0", lambda match: saved[int(match.group(1))], text)


def convert(text, spans):
    text, saved = mask(text, spans)
    for _, pattern, replacement in RULES:
        text = pattern.sub(replacement, text)
    return unmask(text, saved)


LINK = re.compile(r"(\]\()([^)\s]+)(\))")
REFERENCE = re.compile(r"(?m)^(\[[^\]\n]+\]:\s*)(\S+)")


def convert_links(text):
    """Only the targets of relative markdown links: the prose of a record is history, its links must stay valid."""

    def target(match):
        value = match.group(2)
        if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", value) or value.startswith("#"):
            return match.group(0)
        return match.group(1) + rename_text(value) + match.group(3)

    def reference(match):
        value = match.group(2)
        if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", value) or value.startswith("#"):
            return match.group(0)
        return match.group(1) + rename_text(value)

    return REFERENCE.sub(reference, LINK.sub(target, text))


# --------------------------------------------------------------------------------------------------
# Cargo.lock
# --------------------------------------------------------------------------------------------------
def name_of(entry):
    return entry.strip().strip(",").strip('"').split(" ")[0]


def merge_sorted(ours, others, key):
    """Cargo sorts by name; `others` is already sorted, `ours` is sorted here, the merge keeps both orders."""
    ours = sorted(ours, key=key)
    merged = []
    index = 0
    for item in others:
        while index < len(ours) and key(ours[index]) < key(item):
            merged.append(ours[index])
            index += 1
        merged.append(item)
    merged.extend(ours[index:])
    return merged


def fix_lock(text):
    body = text.rstrip("\n")
    parts = body.split("\n\n")
    header, blocks = parts[0], parts[1:]
    packages = []
    for block in blocks:
        if not block.startswith("[[package]]"):
            raise SystemExit("Cargo.lock: a block that is not a package; this script knows only packages")
        lines = block.split("\n")
        out, index = [], 0
        while index < len(lines):
            line = lines[index]
            if line.startswith("name = "):
                line = rename_text(line)
            if line == "dependencies = [":
                entries = []
                index += 1
                while lines[index] != "]":
                    entries.append(rename_text(lines[index]))
                    index += 1
                ours = [e for e in entries if name_of(e).startswith(NEW)]
                others = [e for e in entries if not name_of(e).startswith(NEW)]
                out.append(line)
                out.extend(merge_sorted(ours, others, name_of))
                line = lines[index]
            out.append(line)
            index += 1
        packages.append("\n".join(out))

    def package_name(block):
        return re.search(r'(?m)^name = "([^"]*)"', block).group(1)

    ours = [b for b in packages if package_name(b).startswith(NEW)]
    others = [b for b in packages if not package_name(b).startswith(NEW)]
    merged = merge_sorted(ours, others, package_name)
    return "\n\n".join([header, *merged]) + "\n"


# --------------------------------------------------------------------------------------------------
# Registries and the generated page
# --------------------------------------------------------------------------------------------------
def sort_registry(text):
    lines = text.split("\n")
    assert lines[-1] == "", "a registry ends with a newline"
    lines = lines[:-1]
    head = []
    while lines and (lines[0].startswith("#") or lines[0].startswith("code\t")):
        head.append(lines.pop(0))
    if any(line.startswith("#") or not line for line in lines):
        raise SystemExit("a registry holds a comment or a blank line below its header; sort it by hand")
    lines.sort(key=lambda line: line.split("\t")[0])
    return "\n".join(head + lines) + "\n"


def sort_reference(text):
    out, rows = [], []

    def flush():
        rows.sort(key=lambda row: row.split("`")[1])
        out.extend(rows)
        rows.clear()

    for line in text.split("\n"):
        if line.startswith("| `"):
            rows.append(line)
        else:
            flush()
            out.append(line)
    flush()
    return "\n".join(out)


# --------------------------------------------------------------------------------------------------
# Links of the markdown files, for the before/after comparison
# --------------------------------------------------------------------------------------------------
def slug(heading):
    heading = re.sub(r"`", "", heading.strip()).lower()
    heading = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading)
    heading = re.sub(r"[^\w\- ]", "", heading, flags=re.U)
    return heading.replace(" ", "-")


def broken_links(files):
    import posixpath

    markdown = [f for f in files if f.endswith(".md") and os.path.isfile(f)]
    anchors = {}
    for name in markdown:
        found, seen, fence = set(), {}, False
        with open(name, encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("```"):
                    fence = not fence
                if fence:
                    continue
                match = re.match(r"^(#{1,6})\s+(.*?)\s*#*\s*$", line)
                if match:
                    base = slug(match.group(2))
                    count = seen.get(base, 0)
                    seen[base] = count + 1
                    found.add(base if count == 0 else f"{base}-{count}")
                for tag in re.finditer(r'<a id="([^"]+)"', line):
                    found.add(tag.group(1))
        anchors[name] = found
    broken = []
    for name in markdown:
        fence = False
        with open(name, encoding="utf-8") as handle:
            for number, line in enumerate(handle, 1):
                if line.startswith("```"):
                    fence = not fence
                if fence:
                    continue
                for match in re.finditer(r"\]\(([^)\s]*?)(?:#([^)\s]+))?\)", line):
                    path, anchor = match.group(1), match.group(2)
                    if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", path):
                        continue
                    target = name if path == "" else posixpath.normpath(posixpath.join(posixpath.dirname(name), path))
                    if path and not os.path.exists(target):
                        broken.append((name, number, path))
                    elif anchor and target in anchors and anchor not in anchors[target]:
                        broken.append((name, number, f"{path}#{anchor}"))
    return broken


def main():
    protect = Protect(os.path.join(SELF_DIR, "PROTECT.txt"))
    check_only = "--check" in sys.argv
    if git("status", "--porcelain").strip() and "--allow-dirty" not in sys.argv:
        raise SystemExit("the work tree is not clean: commit or stash first (or pass --allow-dirty)")
    files = [p for p in tracked() if not p.startswith(SELF_PREFIX)]
    links_before = broken_links(files)

    # Digests of the tracked files as they are now, for step 5.
    before = {}
    for path in files:
        with open(path, "rb") as handle:
            before[path] = hashlib.sha256(handle.read()).hexdigest()

    # 1. paths
    moves = {}
    for path in files:
        new = protect.new_path(path)
        if new != path:
            moves[path] = new
    targets = list(moves.values())
    if len(set(targets)) != len(targets) or any(new in set(files) for new in targets):
        raise SystemExit("two paths would land on one name")
    for old, new in sorted(moves.items()):
        os.makedirs(os.path.dirname(new) or ".", exist_ok=True)
        git("mv", old, new)
    renamed = {old: moves.get(old, old) for old in files}

    # 2. content
    changed = {}
    for old, path in renamed.items():
        mode = protect.mode(old)
        if mode == "keep" or path.endswith("Cargo.lock"):
            continue
        text = read_text(path)
        if text is None:
            continue
        new_text = convert_links(text) if mode == "links" else convert(text, protect.spans_for(old))
        if new_text != text:
            write_text(path, new_text)
            changed[path] = old

    # 3. Cargo.lock files
    for old, path in renamed.items():
        if path.endswith("Cargo.lock"):
            text = read_text(path)
            new_text = fix_lock(text)
            if new_text != text:
                write_text(path, new_text)
                changed[path] = old

    # 4. registries and the generated page
    for path in renamed.values():
        if re.fullmatch(r".*/registry/[^/]+\.tsv", path) and os.path.isfile(path):
            text = read_text(path)
            new_text = sort_registry(text)
            if new_text != text:
                write_text(path, new_text)
                changed[path] = path
    page = "docs/reference/diagnostics.md"
    if os.path.isfile(page):
        text = read_text(page)
        new_text = sort_reference(text)
        if new_text != text:
            write_text(page, new_text)

    # 5. plain-file digests: a token that was the digest of a tracked file becomes the digest of that file now.
    # Rewriting a file changes its own digest, so the pass repeats until nothing moves.
    history = {old: [before[old]] for old in renamed}
    hexes = re.compile(r"(?<![0-9a-fA-F])[0-9a-f]{64}(?![0-9a-fA-F])")
    rewritten = set()
    for _ in range(8):
        digest_map = {}
        for old, path in renamed.items():
            with open(path, "rb") as handle:
                now = hashlib.sha256(handle.read()).hexdigest()
            if now != history[old][-1]:
                history[old].append(now)
            for earlier in history[old][:-1]:
                digest_map[earlier] = history[old][-1]
        moved = False
        for old, path in renamed.items():
            if protect.mode(old) == "keep":
                continue
            text = read_text(path)
            if text is None:
                continue
            new_text = hexes.sub(lambda match: digest_map.get(match.group(0), match.group(0)), text)
            if new_text != text:
                write_text(path, new_text)
                rewritten.add(path)
                moved = True
        if not moved:
            break
    else:
        raise SystemExit("the digests of the files do not settle")
    digest_inputs = sum(1 for old in renamed if len(history[old]) > 1)
    rewritten = len(rewritten)

    # 6. format, then the leftover scan
    if "--no-fmt" not in sys.argv:
        subprocess.run(["cargo", "fmt", "--all"], check=True)
    git("add", "-A")
    leftovers = []
    reverse = {new: old for old, new in renamed.items()}
    now_tracked = [p for p in tracked() if not p.startswith(SELF_PREFIX)]
    for path in now_tracked:
        if LEFTOVER.search(path) and not any(Protect._matches(entry, reverse.get(path, path)) for entry in protect.keepname):
            leftovers.append(f"{path}: the path")
        text = read_text(path)
        if text is None:
            continue
        old = reverse.get(path, path)
        mode = protect.mode(old)
        if mode == "keep":
            continue
        if mode == "links":
            for match in list(LINK.finditer(text)) + list(REFERENCE.finditer(text)):
                if LEFTOVER.search(match.group(2)) and not re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", match.group(2)):
                    leftovers.append(f"{path}: link target {match.group(2)}")
            continue
        masked, _ = mask(text, protect.spans_for(old))
        for number, line in enumerate(masked.split("\n"), 1):
            if LEFTOVER.search(line):
                leftovers.append(f"{path}:{number}: {line.strip()[:160]}")
    links_after = broken_links(now_tracked)

    print(f"paths moved: {len(moves)}")
    print(f"files rewritten: {len(changed)}; digests rewritten in {rewritten} files ({digest_inputs} files with a changed digest)")
    print(f"broken markdown links before/after: {len(links_before)}/{len(links_after)}")
    for item in links_after:
        if (item[0], item[2]) not in {(b[0], b[2]) for b in links_before} and rename_text(item[2]) == item[2]:
            print(f"  new broken link: {item[0]}:{item[1]} -> {item[2]}")
    if leftovers:
        print(f"LEFTOVER: {len(leftovers)} places still spell the old name:", file=sys.stderr)
        for item in leftovers[:200]:
            print("  " + item, file=sys.stderr)
        raise SystemExit(1)
    print("no leftover")


if __name__ == "__main__":
    main()
