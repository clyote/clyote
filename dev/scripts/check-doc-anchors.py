#!/usr/bin/env python3
"""Check that every link from one of our documents to a section of another finds that section.

    dev/scripts/check-doc-anchors.py

Reads the tracked Markdown files and needs no build. A link is checked when it names a fragment in
a Markdown file of this repository: `#section`, `page.md#section`, or the same page by its address
on GitHub. The anchor of a heading is the one GitHub gives it.

Exit status: 0 when every link finds its section, 1 with one line per link that does not.
"""

import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[2]
ON_GITHUB = "https://github.com/clyote/clyote/blob/main/"
FENCE = re.compile(r"^\s*(```+|~~~+)")
HEADING = re.compile(r"^ {0,3}#{1,6}\s+(.*?)(?:\s+#+)?\s*$")
EXPLICIT = re.compile(r"""<a\s+(?:id|name)=["']([^"']+)["']""")
# `[text](target)`, `href="target"` and `[label]: target`.
LINK = re.compile(r"""\]\(\s*<?([^)\s>]+)>?[^)]*\)|href=["']([^"']+)["']|^\s*\[[^\]^]+\]:\s*<?(\S+?)>?\s*$""")


def outside_fences(text):
    """(line number, line) of the lines that are not in a fenced code block."""
    fence = None
    for number, line in enumerate(text.splitlines(), 1):
        found = FENCE.match(line)
        if found:
            if fence is None:
                fence = found[1]
            elif found[1].startswith(fence) and line.strip() == found[1]:
                fence = None
            continue
        if fence is None:
            yield number, line


def slug(heading):
    text = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", heading)
    # Outside backticks `<name>` is a tag and gives no text; inside them it is text.
    parts = text.split("`")
    parts[::2] = [re.sub(r"<[^>]*>", "", part) for part in parts[::2]]
    text = "".join(parts).replace("*", "").strip().lower()
    return "".join(c for c in text if c.isalnum() or c in " -_").replace(" ", "-")


def anchors(path):
    found = set()
    seen = {}
    for _, line in outside_fences(path.read_text(encoding="utf-8", errors="replace")):
        found.update(EXPLICIT.findall(line))
        heading = HEADING.match(line)
        if heading:
            name = slug(heading[1])
            count = seen.get(name, 0)
            seen[name] = count + 1
            found.add(name if not count else f"{name}-{count}")
    return found


def documents():
    listed = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "--cached", "--others", "--exclude-standard", "*.md"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    # The packaged copies are written from the pages they copy.
    return [ROOT / name for name in listed if "/packaged/" not in name and (ROOT / name).is_file()]


def main():
    known = {}
    links = 0
    wrong = []
    for path in documents():
        for number, line in outside_fences(path.read_text(encoding="utf-8", errors="replace")):
            for groups in LINK.findall(line):
                target = next(group for group in groups if group)
                address, _, fragment = target.partition("#")
                if not fragment:
                    continue
                if address.startswith(ON_GITHUB):
                    page = ROOT / unquote(address[len(ON_GITHUB) :].split("?")[0])
                elif "://" in address or address.startswith("mailto:"):
                    continue
                else:
                    page = (path.parent / unquote(address)).resolve() if address else path
                if page.suffix != ".md":
                    continue
                links += 1
                if not page.is_file():
                    wrong.append(f"{path.relative_to(ROOT)}:{number}: there is no page `{address}`")
                    continue
                if page not in known:
                    known[page] = anchors(page)
                if unquote(fragment) not in known[page]:
                    wrong.append(f"{path.relative_to(ROOT)}:{number}: no section `#{fragment}` in {page.relative_to(ROOT)}")
    for entry in wrong:
        print(entry)
    print(f"check-doc-anchors: {links} links to a section, {len(wrong)} that find none", file=sys.stderr)
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
