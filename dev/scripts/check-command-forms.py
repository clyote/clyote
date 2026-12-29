#!/usr/bin/env python3
"""Check that no tracked text teaches a command in a form from before 0.1.5.

    dev/scripts/check-command-forms.py [<file>...]

A command reads verb, kind, name: `clyote run pipeline orders`, not `clyote run orders`. The binary
still takes the former forms, so `check-doc-commands.py`, which asks the binary, does not see them.
This script reads the text of the files and needs no build. The verbs that take a kind are read
from `core/runtime/src/grammar.rs`.

It looks for:
- a command written `clyote ...` (also through a variable or an image) without the kind, or with
  `manifest` where `source` is the word;
- the same in inline code that leaves `clyote` out, and in the argument lists of YAML, JSON,
  Terraform and Python files and of `--args=`;
- a former name of a command (`infer schema`, `update`, `ops iceberg`, ...), of an option or of an MCP
  tool, and `--serve-project`;
- `sample` as a command: a sample is taught as `run pipeline|source NAME --sample`;
- in `clyote query`, a table named without `raw.`, `transformed.` or `enriched.`.

In Rust sources, `clyote sample` and `{CLI} sample` alone are looked for (the grammar tests cover
the rest), and in the help goldens `sample pipeline` and `sample source`.

Not read: the changelog, the upgrade notes (`## From ...` sections of
`docs/operations/upgrading.md`) and tests.

Exit status: 0 when nothing is found, 1 with one line per finding.
"""

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
UPGRADING = "docs/operations/upgrading.md"
KINDS = ("pipeline", "source", "project")
SKIPPED_NAMES = {"CHANGELOG.md", "Cargo.lock", Path(__file__).name}
SKIPPED_SUFFIXES = {".png", ".jpg", ".gif", ".ico", ".pb", ".gz", ".zip", ".parquet", ".avro"}
# Texts of tests and of records, which write former forms on purpose or hold what a run printed.
SKIPPED_PARTS = ("/tests/fixtures/", "/tests/golden/", "/tests/snapshots/", "/tests/unit/")
# Global options of the program: whether each takes a value.
GLOBALS = {
    "--json": False,
    "--quiet": False,
    "-q": False,
    "--verbose": False,
    "--dotenv": False,
    "--log-level": True,
    "--log-format": True,
    "--config-location": True,
}
FORMER_TOOLS = re.compile(
    r"\b(list_manifests|show_manifest|create_manifest|infer_schema|ops_history_(?:audit|index)"
    r"|ops_attachments_(?:inventory|sync)|ops_iceberg|ops_flat_parts|enrich_taxonomy_(?:propose|approve|drift)"
    r"|from_openapi)\b"
)
# Commands under a former name, with the words that replaced it.
RENAMED = {
    ("infer", "schema"): "detect schema",
    ("update",): "list updates",
    ("ops", "history", "audit"): "ops audit history",
    ("ops", "history", "index"): "ops index history",
    ("ops", "attachments", "inventory"): "ops list attachments",
    ("ops", "attachments", "sync"): "ops copy attachments",
    ("ops", "iceberg"): "ops expire snapshots",
    ("ops", "flat-parts"): "ops publish files",
    ("enrich", "eval"): "enrich evaluate",
    ("enrich", "ledger", "release"): "enrich release budget",
    ("enrich", "taxonomy", "propose"): "enrich propose taxonomy",
    ("enrich", "taxonomy", "approve"): "enrich approve taxonomy",
    ("enrich", "taxonomy", "drift"): "enrich detect drift",
}
# Option names that no command teaches any more.
FORMER_OPTIONS = re.compile(r"(?<![\w-])(--(?:from-openapi|max-rows|max-pages|show|select|dotenv|mode))(?![\w-])")
# Lines of other programs that have an option of the same name, and the `init` that a dated design
# note quotes as it was.
OTHER_PROGRAMS = re.compile(r"\b(?:dbt|redpanda)\b|\binit --mode\b")
# `manifest` as the kind word of a command; the word in front of a sentence is not one.
NOUNS = ("create", "list", "show", "remove", "validate", "help")


def verbs():
    """{words of a command: kinds it takes}, from the tables of the grammar."""
    text = (ROOT / "core/runtime/src/grammar.rs").read_text(encoding="utf-8")
    sets = {"PIPELINE": ("pipeline",), "SOURCE": ("source",), "BOTH": ("pipeline", "source")}
    found = {}
    for constant, prefix in (("CLYOTE", ()), ("OPS", ("ops",)), ("ENRICH", ("enrich",))):
        start = text.index("verbs:", text.index(f"const {constant}: Grammar"))
        body = text[start : text.index("former:", start)]
        for words, kinds in re.findall(
            r"(?:verb|of_source)\(\s*&\[([^\]]*)\],\s*(&\[[^\]]*\]|\w+)", body
        ):
            taken = sets.get(kinds) or tuple(k.lower() for k in re.findall(r"Kind::(\w+)", kinds))
            found[prefix + tuple(re.findall(r'"([^"]+)"', words))] = taken
    return found


VERBS = verbs()
FIRST_WORDS = {words[0] for words in VERBS}


def clean(token):
    return token.strip("\"'`,.:;()[]{}*")


def words_after(rest):
    """The words of one command, from the text that follows the program's name."""
    rest = re.split(r"`|\s\|\s|&&|\|\||;|\s#\s|</|\s\\n|\\n", rest)[0]
    return [token for token in rest.split() if token != "\\"]


def judge(tokens, bare_is_old=True):
    """Why the words of a command teach a former form, or None."""
    index = 0
    while index < len(tokens):
        name = clean(tokens[index]).split("=")[0]
        if name not in GLOBALS:
            break
        index += 2 if GLOBALS[name] and "=" not in tokens[index] else 1
    tokens = tokens[index:]
    if not tokens:
        return None
    first = clean(tokens[0])
    if len(tokens) > 1 and first in NOUNS:
        second = clean(tokens[1])
        if second in ("manifest", "manifests"):
            return f"`{first} {second}` is `{first} source{'s' if second.endswith('s') else ''}`"
    words = None
    for length in (3, 2, 1):
        candidate = tuple(clean(token) for token in tokens[:length])
        if candidate in RENAMED:
            return f"`{' '.join(candidate)}` is `{RENAMED[candidate]}`"
        if candidate in VERBS:
            words = candidate
            break
    if words is None:
        return None
    if words == ("sample",):
        return SAMPLE
    rest = tokens[len(words) :]
    kinds = VERBS[words]
    named = " ".join(words)
    # A sentence may end at the verb: `clyote run`.
    ended = tokens[len(words) - 1].rstrip("\"'`)]").endswith((".", ",", ":", ";"))
    after = "" if ended or not rest else clean(rest[0])
    if after in kinds:
        return judge_kind(words, after, rest[1:])
    if after == "manifest":
        return f"`{named} manifest` is `{named} source`"
    if after in ("--help", "-h") or (words == ("serve",) and after == "token-digest"):
        return None
    if words == ("validate",) and (not after or after in ("--pipeline", "--json", "--dir")):
        return None
    # In a sentence, `clyote validate refuses it` names the command, which stands alone.
    if words == ("validate",) and re.fullmatch(r"[a-z]+", after) and after not in ("orders",):
        return None
    if words == ("remove", "sample") and any(clean(token) == "--all" for token in rest):
        return None
    if not after and not bare_is_old:
        return None
    return f"`{named}` has no kind: write `{named} {'|'.join(kinds)}`"


def judge_kind(words, kind, rest):
    """What is wrong after the kind."""
    if words == ("export",) and kind == "pipeline" and rest:
        name = clean(rest[0])
        if not name.startswith(("-", "<", "$")) and "." in name and "/" not in name:
            part = name.split(".")[1]
            # `.STAGE` and `.STREAM` are taken; a step is not the name of its tables.
            if part in ("extract", "transform", "enrich"):
                return "`export` names tables: `.raw`, `.transformed` or `.enriched`"
    return None


PROGRAM = re.compile(
    r"""(?:(?<![\w.\-])clyote(?::[\w.<>${}-]+)?(?:@sha256:[\w<>-]+)?
          |"?\$\{?\w*(?:CLYOTE|clyote)\w*\}?"?
          |"\$(?:bin|binary)")
        (?=\s)""",
    re.VERBOSE,
)
SPAN = re.compile(r"(?<!`)`([^`\n]+)`(?!`)")
INLINE_LIST = re.compile(r"\[([^\[\]]*)\]")
ITEM = re.compile(r"""^(\s*)-\s+["']?([^"'\n#]*?)["']?\s*(?:#.*)?$""")
LIST_KEY = re.compile(r"""(?:^|[\s{])["']?(args|command|arguments|cmd|CMD|ENTRYPOINT)["']?\s*[:=]?\s*$""")
ARGS_FLAG = re.compile(r"""--args[ =]["']?([a-z][^\s"']*,[^\s"']*)""")
# A verb in a Python list of arguments, followed by the Pipeline where its kind goes.
PYTHON_WORD = re.compile(
    r"""["'](run|sample|check|status|serve|query|export|repair)["']\s*,"""
    r"""(?!\s*["'](?:pipeline|source|project)["'])[^,\]\)]*(?i:pipeline|selected|\.yaml)"""
)
SQL_TABLE = re.compile(r"""\b(?:FROM|JOIN)\s+(?!raw\.|transformed\.|enriched\.)([A-Za-z_"][\w"]*)""", re.IGNORECASE)


SAMPLE = "a sample is written `run pipeline|source NAME --sample`"
RUST_SAMPLE = re.compile(r"(?:\bclyote|\{CLI\}|\{cli\}|`\{\}) sample\b")
HELP_SAMPLE = re.compile(r"(?<![\w-])(?<!remove )(?<!list )sample (?:pipeline|source)\b")


def old_option(tokens):
    """An option that the command of `tokens` still takes and no text teaches."""
    words = [clean(token) for token in tokens]
    flags = {word.split("=")[0] for word in words if word.startswith("--")}
    if words[:2] == ["create", "pipeline"]:
        if "--all" in flags:
            return "`create pipeline --all` is the default: leave it out"
        if "--url" in flags and "--source" not in flags:
            return "the address of a list is `create pipeline --source URL`"
    sampled = words[:2] == ["run", "pipeline"] and "--sample" in flags
    if (words[:2] == ["export", "pipeline"] or sampled) and "--stream" in flags:
        return "one stream of a Pipeline is written `PIPELINE.STREAM`"
    if words[:1] == ["export"] and "--max-records" in flags:
        return "`export --max-records` is `export --limit`"
    return None


def looks_like_argument(token):
    return (
        token.startswith(("-", "<", "$"))
        or token.isupper()
        or re.search(r"[./_-]", token) is not None
        or token in ("orders", "name", "pipeline.yaml")
    )


def judge_span(span):
    """Inline code that leaves `clyote` out."""
    tokens = span.split()
    # `export NAME=value` is the shell's.
    if len(tokens) < 2 or (tokens[0] == "export" and "=" in tokens[1]):
        return None
    if clean(tokens[0]) in NOUNS and clean(tokens[1]) in ("manifest", "manifests"):
        return judge(tokens)
    if clean(tokens[0]) in ("infer", "ops", "enrich") and tuple(tokens[1:]):
        if any(tuple(tokens[:length]) in RENAMED for length in (2, 3)):
            return judge(tokens)
    if clean(tokens[0]) not in FIRST_WORDS | {"sample"}:
        return None
    # `sample: true` is an argument of a tool, not the command.
    if clean(tokens[0]) == "sample":
        sample_command = tokens[0] == "sample" and (tokens[1] in ("pipeline", "source") or tokens[1].startswith("-"))
        return SAMPLE if sample_command else None
    # `run --sample` names the command without a Pipeline, as `run` alone does.
    if tokens == ["run", "--sample"]:
        return None
    reason = judge(tokens, bare_is_old=False)
    if reason is None:
        return None
    length = next((n for n in (3, 2, 1) if tuple(tokens[:n]) in VERBS), 1)
    if len(tokens) <= length:
        return None
    after = clean(tokens[length])
    if "has no kind" in reason and not (after and looks_like_argument(after)):
        return None
    return reason


def items_of(text):
    """The strings of an inline list, or None when it is not one of plain words."""
    items = [item.strip() for item in text.split(",") if item.strip()]
    if not items:
        return None
    return [item.strip("\"'") for item in items]


def judge_list(items):
    """The words of an argument list, with the program's name left out."""
    if items and re.fullmatch(r"(.*/)?clyote", items[0]):
        items = items[1:]
    return judge([item.replace(" ", "_") for item in items]) if items else None


def lists_of(lines):
    """(line number, words) of every block list under a key that holds arguments."""
    index = 0
    while index < len(lines):
        if not LIST_KEY.search(lines[index]):
            index += 1
            continue
        start = index + 1
        items = []
        indent = None
        cursor = start
        while cursor < len(lines):
            if lines[cursor].strip().startswith("#"):
                cursor += 1
                continue
            found = ITEM.match(lines[cursor])
            if not found or (indent is not None and found[1] != indent):
                break
            indent = found[1]
            items.append(found[2])
            cursor += 1
        if items:
            yield start + 1, items
        index = max(cursor, index + 1)


def joined(lines, prose):
    """(line number, line) with a command cut by a backslash, by an open SQL quote or, in prose, by
    the end of a line inside inline code, joined."""
    index = 0
    while index < len(lines):
        number, line = index + 1, lines[index]
        index += 1
        while line.rstrip().endswith("\\") and index < len(lines):
            line = f"{line.rstrip()[:-1]} {lines[index].strip()}"
            index += 1
        if prose and line.count("`") % 2 and "```" not in line and index < len(lines):
            line = f"{line} {lines[index].strip()}"
            index += 1
        if "clyote query" in line:
            while line.count('"') % 2 and index < len(lines):
                line = f"{line} {lines[index].strip()}"
                index += 1
        yield number, line


def readable(path, name):
    """The lines to read, with the upgrade notes blanked."""
    text = path.read_text(encoding="utf-8", errors="replace")
    if "\0" in text:
        return []
    if path.suffix == ".svg":
        text = re.sub(r"<[^>\n]*>", "", text)
    lines = text.splitlines()
    if name.endswith(UPGRADING.split("/", 1)[1]):
        old = False
        for index, line in enumerate(lines):
            if line.startswith("## "):
                old = line.startswith("## From ")
            if old:
                lines[index] = ""
    return lines


def program_findings(path, name):
    """The sample command in a Rust source or a help golden: its texts and doc comments."""
    rule = RUST_SAMPLE if path.suffix == ".rs" else HELP_SAMPLE
    text = path.read_text(encoding="utf-8", errors="replace")
    for number, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith("//") and not stripped.startswith("///"):
            continue
        if rule.search(line):
            yield number, SAMPLE, stripped


def findings(path, name):
    if path.suffix == ".rs" or "/tests/fixtures/help/" in f"/{name}":
        if path.suffix != ".rs" or not (name.endswith("tests.rs") or "/tests/" in f"/{name}"):
            yield from program_findings(path, name)
        return
    lines = readable(path, name)
    for number, line in joined(lines, path.suffix == ".md"):
        reasons = []
        for found in PROGRAM.finditer(line):
            tokens = words_after(line[found.end() :])
            reason = judge(tokens) or old_option(tokens)
            if reason:
                reasons.append(reason)
            # A line of the program's output is kept as the program prints it.
            if "Find the rows:" not in line and (tokens and tokens[0] == "query"):
                for sql in re.findall(r'"([^"]*\bSELECT\b[^"]*)"', line[found.end() :], re.IGNORECASE):
                    for table in SQL_TABLE.findall(sql):
                        reasons.append(f"SQL names `{table}` without `raw.`, `transformed.` or `enriched.`")
        for span in SPAN.findall(line):
            if not PROGRAM.search(span + " "):
                reason = judge_span(span.strip()) or old_option(span.split())
                if reason:
                    reasons.append(reason)
        for match in INLINE_LIST.finditer(line):
            items = items_of(match[1])
            if not items or len(items) < 2:
                continue
            before = line[: match.start()]
            named = re.fullmatch(r"(.*/)?clyote", items[0]) and not re.search(r"tags\s*=\s*$", before)
            if LIST_KEY.search(before) or named:
                reason = judge_list(items)
                if reason:
                    reasons.append(reason)
        for words in ARGS_FLAG.findall(line):
            reason = judge(words.split(","))
            if reason:
                reasons.append(reason)
        for tool in FORMER_TOOLS.findall(line):
            # The MCP prompt that writes a manifest is still called `create_manifest`.
            if tool == "create_manifest" and "prompt" in line.lower():
                continue
            reasons.append(f"`{tool}` is a former name of an MCP tool or argument")
        if not OTHER_PROGRAMS.search(line):
            for option in FORMER_OPTIONS.findall(line):
                reasons.append(f"`{option}` is a former name of an option")
        if "--serve-project" in line:
            reasons.append("`serve --serve-project FILE` is `serve project FILE`")
        for reason in dict.fromkeys(reasons):
            yield number, reason, line.strip()
    if path.suffix == ".py":
        text = "\n".join(lines)
        for found in PYTHON_WORD.finditer(text):
            number = text.count("\n", 0, found.start()) + 1
            yield number, f'"{found[1]}" is followed by no kind', lines[number - 1].strip()
    for number, items in lists_of(lines):
        reason = judge_list(items)
        if reason:
            yield number, reason, " ".join(items)


def tracked():
    listed = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "--cached", "--others", "--exclude-standard"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    for name in listed:
        path = ROOT / name
        if (
            path.is_file()
            and path.name not in SKIPPED_NAMES
            and path.suffix not in SKIPPED_SUFFIXES
            and (
                "/tests/fixtures/help/" in f"/{name}"
                or not any(part in f"/{name}" for part in SKIPPED_PARTS)
            )
            # The two checkers name the former forms to find them.
            and name not in ("dev/scripts/check-command-forms.py", "dev/scripts/check-doc-commands.py")
        ):
            yield path, name


def main(arguments):
    if arguments and arguments[0] in ("-h", "--help"):
        print(__doc__, file=sys.stderr)
        return 2
    files = [(Path(name).resolve(), name) for name in arguments] or list(tracked())
    wrong = [
        f"{name}:{number}: {reason}: {line[:160]}"
        for path, name in files
        for number, reason, line in findings(path, name)
    ]
    for entry in wrong:
        print(entry)
    print(
        f"check-command-forms: {len(files)} files, {len(wrong)} former forms", file=sys.stderr
    )
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
