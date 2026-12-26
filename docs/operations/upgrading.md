# Upgrading

How to move a deployment to a newer Clyote and how to go back. 0.1.0 is the first public version: there is no earlier one to upgrade from.

## See what is newer

[`clyote update`](../reference/cli.md#clyote-update) says the newest release, the command that takes it the way you installed Clyote, and the newer versions of the published sources your Pipelines name. It only looks: you decide what to change.

### The daily line

At a terminal, a command may end with one line on standard error, at most once a day:

```text
Clyote 0.1.3 is out (this is 0.1.2): clyote update
```

or `2 sources of this project have a newer version: clyote update`.

It is for a person only. It never appears when standard error is not a terminal (a scheduled run, a pipe, a container without one), with `--json`, `--quiet` or `--log-format json`, with `CI` set, after `serve`, `mcp`, `update` or `completions`, or in the published container image. It never changes standard output, an exit code or what a command does.

What it costs and sends: after at most 24 hours a command looks again, with the two `GET` requests of public files that [`clyote update`](../reference/cli.md#clyote-update) sends, with no identifier and no name of anything in your project. The answer is kept in your cache folder (`$XDG_CACHE_HOME/clyote/update.json`, else `~/.cache/clyote/`, or `~/Library/Caches/clyote/` on macOS). A command waits for the answer one second at most, counted from its start; a failure says nothing.

To turn it off, for yourself or for a project:

```sh
export CLYOTE_NO_UPDATE_CHECK=1
```

or `update_check: false` in [`settings.yaml`](deployment-contract.md#shared-settings-settingsyaml). Both stop the looking and the line. `clyote update` still works when you run it.

## Upgrade

1. Read the section of the [changelog](../../CHANGELOG.md) of every version after the one you run, up to the one you move to. What a release asks of you is written there.
2. Take the new version the way you installed Clyote:

   | Installed with | New version |
   |---|---|
   | `install.sh` | Run it again. `CLYOTE_VERSION=X.Y.Z` picks a version ([install](install.md)) |
   | Homebrew | `brew upgrade clyote` |
   | Container image | Deploy the digest of the new release: `deploy/resolve-image.sh X.Y.Z` prints it after `cosign verify` accepted its signature ([resolve a release image](deployment-contract.md#resolve-a-release-image)) |
   | `cargo` | `cargo install --locked clyote@X.Y.Z` |

3. Move every job that writes to a destination to the same version: schedulers, `serve` processes, orchestrator tasks and stage jobs.
4. Keep the version or the digest you ran before. It is how you go back.

## Go back

Install the version you ran before, the same way: `CLYOTE_VERSION` for `install.sh`, the previous digest for the image, `clyote@X.Y.Z` for `cargo`.

A version that added something may have left it behind. Before you go back:

- **Take new keys out of your documents.** A Clyote refuses a key of a Pipeline that it does not know (`CLY-DOCUMENT-UNKNOWN-FIELD`), and it refuses a manifest whose `min_clyote` is above its own version.
- **A published source named `official:<id>@<version>` is new after 0.1.1.** An older Clyote refuses that text. To go back, copy `manifests/official/<id>/<version>/manifest.yaml` (and its `.pb` file, when it has one) to `manifests/<id>/` and write `manifest: <id>` in the Pipeline.
- **`update_check` of `settings.yaml` is new after 0.1.1.** An older Clyote refuses a settings file with it: take the key out.
- **State of a newer form is refused, not guessed.** A Clyote that meets a commit pointer of a version it does not know stops and changes nothing ([commit pointer archive, Rollback](commit-pointer-archive.md#rollback)).

## What a version number promises

Versions go up one at a time: 0.1.1, 0.1.2, 0.1.3. What a release asks of the person who upgrades decides which part goes up.

| Goes up | When | What you do |
|---|---|---|
| `0.1.x` | Fixes and additions. Pipelines, manifests, stored state and commands keep working; an old form of a command may print one line with the new one | Upgrade |
| `0.x.0` | A command, a document or a default changes or goes away, or data, configuration or state move to another place | Read the changelog, then upgrade |
| `1.0.0` | The commands, the documents and the output columns are declared stable | |

A security fix or a wrong result may have to refuse something that worked, even in `0.1.x`. The changelog then says so under `Changed` or `Fixed`.
