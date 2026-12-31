# Release numbers

Binary size and peak memory are published for each release. Every figure comes from the hosted
memory gate. This page says what the figures are; the figures of a release are with the release, see
[where to read them](#where-to-read-them).

## What the numbers are

- **cgroup peak:** `memory.peak` of the container that runs a workload. It includes the
  workload's child process, its provider and its memory-backed `/tmp`. The gate judges
  every workload against this figure.
- **child RSS:** the peak resident set of the production `clyote` child
  (`process_peak_rss_kib`). It is the process's own figure, not the container's.
- **Worst cgroup peak share:** for each workload, the highest cgroup peak across its runs,
  as a percentage of the limit. A scaled workload contributes its 1x and 4x runs.
- **Binary size:** the size in bytes of the shipped `clyote` binary, per architecture.

`gate_cli_run_gcs` runs the shipped `clyote run pipeline` against a fake Cloud Storage inside the same
cgroup. The fake keeps every staged object in memory, so the cgroup peak of that row includes
those bytes (`fake_gcs_retained_bytes` in the gate's result line). The cgroup peak therefore
overstates `clyote` by that amount. The child RSS is the process's own peak.

Only the hosted gate can decide an instance size. A local host run, a local container, or the
`memory_estimate` counters in command output are not release figures. A host RSS is not a
cgroup measurement, and the repository does not present one as a guarantee. The target is that a
representative `clyote run pipeline` peaks below 80% of a 512 MiB limit (409 MiB). The gate
margin at 512 MiB is 350 MiB (68%). That margin is provisional, see
[memory sizing](memory-sizing.md).

## How an entry is written

The release workflow renders each entry from the gate's evidence, so no figure is typed by hand.
The renderer reads only the files it is given and prints markdown on stdout:

```sh
dev/scripts/clyote-ci.sh memory-report \
  --evidence <path to a gate summary.json> \
  --binary <arch>=<path to the clyote binary> \
  --release <version> \
  --run-url <URL of the hosted gate run>
```

The same evidence always renders the same text. The command is described in the
[clyote-ci README](../../dev/tools/clyote-ci/README.md).

## Where to read them

On the [releases page](https://github.com/clyote/clyote/releases): the notes of a release end with its
entry, and the same text is the asset `release-numbers-<tag>.md`. The sizes in bytes are also the assets
`binary-size-amd64.txt` and `binary-size-arm64.txt`. The entries are not copied to this page.
