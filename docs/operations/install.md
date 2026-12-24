# Install

`install.sh` puts the `clyote` executable of a release on Linux (x86_64 and arm64, glibc 2.34 or later: Debian 12, Ubuntu 22.04 and newer) or on macOS with Apple silicon.

```sh
curl -fsSL https://clyote.com/install.sh | sh
```

The address redirects to `install.sh` of the [latest release](https://github.com/clyote/clyote/releases/latest) on GitHub. `wget -qO-` works in place of `curl -fsSL`. To read the script first, download it and run `sh install.sh`.

The script downloads the archive of the system, checks it against the sha256 file of the release, runs `clyote --version` from it and then replaces the executable in one rename. A download that fails or is cut changes nothing. It installs to `$HOME/.local/bin`, never uses `sudo` and never edits a shell file: when the directory is not in `PATH` it prints the line to add.

| Variable or option | What it does |
|---|---|
| `CLYOTE_VERSION` | Install this version, such as `0.3.0`, instead of the one of the script |
| `CLYOTE_INSTALL_DIR` | Install into this directory |
| `CLYOTE_DOWNLOAD_BASE` | Download from a mirror of the release downloads |
| `--uninstall` | Remove the executable and the record the script wrote, if the executable did not change since |

`--uninstall` leaves your work in place: `~/.clyote`, with your pipelines, manifests and the data of local runs, and the former `~/.config/clyote` when you have one. It also leaves the folders of your projects and every bucket and database. Remove them yourself when you no longer want them.

The sha256 file comes from the same place as the archive, so it finds a damaged download, not a replaced release. To check who built an archive, verify its attestation with the [GitHub CLI](https://cli.github.com/):

```sh
gh attestation verify clyote-X.Y.Z-linux-amd64.tar.gz --repo clyote/clyote
```

## Homebrew

On macOS with Apple silicon and on Linux:

```sh
brew install clyote/tap/clyote
```

The formula installs the release archive and the bash, zsh and fish completions. `brew upgrade clyote` moves to a newer release once the tap has it.

## Other systems

Every archive, the Homebrew formula and the container image hold every source and destination; `clyote list destinations` lists them.

There is no archive for musl (Alpine), Intel Macs or Windows. Use the container image `ghcr.io/clyote/clyote`, or build from source with Rust 1.98.1 or later:

```sh
cargo install --locked clyote
```

This takes the newest version from [crates.io](https://crates.io/crates/clyote); `clyote@X.Y.Z` picks one. It compiles every dependency, which takes a long time: an earlier, smaller default build took 48 minutes on a machine with 2 cores. It builds every source and destination but DuckDB, whose C++ library it would have to compile or find ([DuckDB in the release](build-features.md#duckdb-in-the-release)). For a commit that is not released, use `cargo install --git https://github.com/clyote/clyote --locked clyote`.

For Windows see the [operator commands](../reference/windows-ops.md).

## macOS and downloaded files

The macOS executable carries no Apple developer signature and is not notarized. macOS checks a file that has the quarantine attribute, which browsers set on what they download. `curl` does not set it, so what `install.sh` installs runs without a question. An archive downloaded with a browser has it, `tar` in a terminal copies it to the executable, and Gatekeeper rejects such a file. If macOS refuses to open `clyote`, remove the attribute:

```sh
xattr -d com.apple.quarantine clyote
```
