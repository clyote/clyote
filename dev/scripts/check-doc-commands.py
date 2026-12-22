#!/usr/bin/env python3
"""Check that every `clyote ...` command the documentation writes exists in the binary.

    dev/scripts/check-doc-commands.py <path-to-clyote> [<file>...]

The binary says which commands and options there are: `help --json`, and `<word> help --json` for
each word that hands its arguments to another surface. Without files, the script reads every tracked
Markdown file except the changelog, and the examples (shell scripts and YAML under `docs/`,
`deploy/`, `sources/` and the `examples/` directories).

A command is read from a line of a code block or script that starts with `clyote`, and from inline
code that does. Lines between `<!-- command-check: off -->` and `<!-- command-check: on -->` are
skipped, for text that names what an earlier version had.

Exit status: 0 when every command exists, 1 with one line per command that does not, 2 on a usage
error or a binary that does not answer.
"""

import json
import re
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
# Names that older releases installed beside `clyote`. A command is written `clyote <word> ...`.
FORMER_NAMES = ("clyote-transform", "clyote-enrich", "clyote-ops", "clyote-mcp")
ALWAYS = {"--help", "-h", "--version", "-V"}
# The words whose commands are a surface of their own, with a `help --json` of its own.
SURFACES = ("enrich", "mcp", "ops", "transform")
# `clyote --all-features` speaks of the build of the executable, not of running it.
CARGO_FLAGS = {"--features", "--all-features", "--no-default-features"}
OPERATORS = set("();<>|&")
PLACEHOLDER = "PLACEHOLDER"


class Command:
    def __init__(self):
        self.options = {}  # flag -> whether it takes a value
        self.positionals = []


def add_arguments(options, positionals, arguments):
    for argument in arguments:
        if "positional" in argument:
            positionals.append(argument["positional"])
            continue
        takes_value = argument.get("value_type") != "boolean"
        for key in ("long", "short"):
            if argument.get(key):
                options[argument[key]] = takes_value


def ask(run):
    try:
        return subprocess.run(
            run, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        sys.exit(f"check-doc-commands: `{' '.join(run)}` failed: {error}")


def help_tree(binary, words, required=True):
    """The `help --json` of the binary or of a surface; None when a surface gives none."""
    run = [binary, *words, "help", "--json"]
    output = ask(run)
    try:
        if output.returncode != 0:
            raise ValueError(output.stderr.strip() or f"exit status {output.returncode}")
        return json.loads(output.stdout)
    except ValueError as error:
        if required:
            sys.exit(f"check-doc-commands: `{' '.join(run)}` failed: {error}")
        return None


def is_old_name(binary, path):
    """Whether the binary answers these words with their new name (exit code 64)."""
    output = ask([binary, *path, "--help"])
    return output.returncode == 64 and " is now " in output.stderr


def load_commands(binary):
    """Every command path of the binary, as a tuple of words."""
    commands = {}

    def merge(prefix, tree, inherited):
        options = dict(inherited)
        add_arguments(options, [], tree.get("global_arguments", []))
        forwarding = []
        for entry in tree["commands"]:
            path = prefix + tuple(entry["path"])
            command = Command()
            command.options.update(options)
            add_arguments(command.options, command.positionals, entry.get("arguments", []))
            if command.positionals == ["args"] and len(path) == 1:
                forwarding.append(path)
            commands[path] = command
        return options, forwarding

    root_options, forwarding = merge((), help_tree(binary, []), {})
    for path in forwarding:
        del commands[path]
        merge(path, help_tree(binary, path), root_options)
    # A surface may run commands that the list of the binary leaves out, as `ops help`, or a word
    # that is hidden as a whole. Its own list names them.
    listed = dict(commands)
    for word in SURFACES:
        tree = help_tree(binary, [word], required=False)
        if tree is not None:
            merge((word,), tree, root_options)
    for path in [path for path in commands if path not in listed]:
        if is_old_name(binary, path):
            del commands[path]
    commands.update(listed)
    return commands, root_options


def check(tokens, commands, root_options):
    """The reason why the words after `clyote` are no command of the binary, or None."""
    prefixes = {path[:end] for path in commands for end in range(len(path) + 1)}
    paths = [()]
    index = 0
    # Options before the first command word.
    while index < len(tokens) and tokens[index].startswith("-") and len(tokens[index]) > 1:
        name, _, value = tokens[index].partition("=")
        if name not in root_options and name not in ALWAYS:
            return f"there is no option `{name}` before a command"
        index += 2 if root_options.get(name) and not value else 1
    while index < len(tokens):
        token = tokens[index]
        if token.startswith("-") or token == PLACEHOLDER:
            break
        # `clyote state show|reset` writes two commands.
        choices = [choice for choice in token.split("|") if choice]
        extended = [path + (choice,) for path in paths for choice in choices]
        if extended and all(path in prefixes for path in extended):
            paths = extended
            index += 1
            continue
        break
    path = paths[0]
    complete = [commands[candidate] for candidate in paths if candidate in commands]
    rest = tokens[index:]
    if len(complete) != len(paths):
        # `clyote ops help` runs; `help --json` lists `help` once, at the top.
        if rest and rest[0] != PLACEHOLDER and not rest[0].startswith("-"):
            return f"there is no command `clyote {' '.join(path + (rest[0],))}`"
    if path == ("help",):
        words = tuple(word for word in rest if not word.startswith("-") and word != PLACEHOLDER)
        if words and words not in prefixes:
            return f"there is no command `clyote {' '.join(words)}`"
    options = dict(root_options)
    for command in complete:
        options.update(command.options)
    for token in rest:
        if token == "--":
            break
        if not token.startswith("-") or len(token) < 2 or token[1].isdigit():
            continue
        for flag in token.split("=")[0].split("|"):
            if flag.startswith("-") and flag not in options and flag not in ALWAYS:
                # `clyote --pipeline` in a sentence about the option of several commands.
                if not path and any(flag in command.options for command in commands.values()):
                    continue
                where = " ".join(("clyote",) + path)
                return f"`{where}` has no option `{flag}`"
    return None


def words_of(text):
    """The arguments of the first command of `text`, up to a pipe, a redirection or a comment."""
    text = re.sub(r"<[A-Za-z0-9 _.,:/|…-]*>", PLACEHOLDER, text)
    text = text.replace("...", PLACEHOLDER).replace("…", PLACEHOLDER)
    # `[--json]` is an option that may be left out; `a[-b]` is one word.
    text = re.sub(r"(?<!\S)\[|\](?!\S)", " ", text)
    # A bare `|` between words is an alternative; with spaces around it, a pipe.
    lexer = shlex.shlex(text, posix=True, punctuation_chars="();<>&")
    lexer.whitespace_split = True
    lexer.commenters = "#"
    tokens = []
    try:
        for token in lexer:
            if token == "|" or set(token) <= OPERATORS:
                break
            tokens.append(token)
    except ValueError:  # an unbalanced quote: a command cut by the end of its line
        pass
    return tokens


def command_in(text):
    """(program name, the text after it) when `text` is a command line that runs Clyote."""
    match = re.match(
        r"""^\s*(?:-\s+)?(?:run:\s+)?(?:\$\s+)?(?:(?:[A-Z_][A-Z0-9_]*=(?:"[^"]*"|'[^']*'|\S*)|sudo|exec|time)\s+)*"""
        r"""(?:[\w.$~/{}-]*/)?(clyote(?:-transform|-enrich|-ops|-mcp)?)(?:\s+(.*))?$""",
        text,
    )
    return (match.group(1), match.group(2) or "") if match else None


def commands_of(path):
    """(line number, command line) of every command a file writes."""
    markdown = path.suffix == ".md"
    fence = None
    skipping = False
    pending = None
    for number, line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
        if "<!-- command-check: off -->" in line:
            skipping = True
        if "<!-- command-check: on -->" in line:
            skipping = False
            continue
        if skipping:
            continue
        stripped = line.strip()
        if markdown and (stripped.startswith("```") or stripped.startswith("~~~")):
            fence = None if fence is not None else stripped[3:].strip()
            pending = None
            continue
        if markdown and fence is None:
            for span in re.findall(r"(?<!`)`([^`]+)`(?!`)", line):
                if command_in(span):
                    yield number, span.strip()
            continue
        if pending:
            start, text = pending
            text = f"{text} {stripped}"
        else:
            start, text = number, line
        if text.rstrip().endswith("\\"):
            pending = (start, text.rstrip()[:-1])
            continue
        pending = None
        if command_in(text):
            yield start, text.strip()


def documentation_files():
    listed = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "--cached", "--others", "--exclude-standard"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    for name in listed:
        path = ROOT / name
        if not path.is_file() or name == "CHANGELOG.md" or "/packaged/" in name:
            continue
        if path.suffix == ".md":
            yield path
        elif path.suffix in (".sh", ".yaml", ".yml") and (
            name.startswith(("docs/", "deploy/", "sources/")) or "/examples/" in name
        ):
            yield path


def main(arguments):
    if not arguments or arguments[0] in ("-h", "--help"):
        print(__doc__, file=sys.stderr)
        return 2
    binary = str(Path(arguments[0]).resolve())
    commands, root_options = load_commands(binary)
    files = [Path(name).resolve() for name in arguments[1:]] or list(documentation_files())
    checked = 0
    wrong = []
    for path in files:
        shown = path.relative_to(ROOT) if path.is_relative_to(ROOT) else path
        for number, line in commands_of(path):
            program, after = command_in(line)
            tokens = words_of(after)
            if program in FORMER_NAMES:
                # A bare name in a sentence, or a version line, is no command.
                if not tokens or not (tokens[0].startswith("-") or tokens[0].islower()):
                    continue
                reason = f"`{program}` is written `clyote {program.removeprefix('clyote-')}`"
            else:
                # Output such as `clyote 0.3.0` or `clyote: error` is no command.
                if tokens and (
                    re.match(r"v?\d+\.\d+|X\.Y", tokens[0])
                    or tokens[0].endswith(":")
                    or tokens[0].split("=")[0] in CARGO_FLAGS
                ):
                    continue
                reason = check(tokens, commands, root_options)
            checked += 1
            if reason:
                wrong.append(f"{shown}:{number}: {reason}: {line}")
    for entry in wrong:
        print(entry)
    print(
        f"check-doc-commands: {checked} commands in {len(files)} files, {len(wrong)} that the binary does not have",
        file=sys.stderr,
    )
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
