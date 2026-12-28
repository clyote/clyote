# Discovering and selecting streams from the terminal

Clyote has no orchestrator UI; the terminal is the control surface. Everything
here is local: nothing is sent to a server, and the result is a `pipeline.yaml`
you keep next to your source manifest.

## See what a source offers

```sh
clyote list streams pipeline ./pipeline.yaml
```

At a terminal the output is a table of the streams; with `--json`, or through a pipe, it lists every stream the manifest declares, including streams a dynamic
resolver produces (`dynamic_streams`), each with `name`, `namespace`,
`supported_sync_modes`, `cursor_field`, `primary_key`, and `json_schema`. A
Pipeline that selects no stream lists all of them. The list reflects
the manifest, not an endpoint: Clyote does not probe a bare URL, so a source such
as `https://api.example.com/v1/` (an example address) needs a manifest that names its
resources (a static list, or a dynamic resolver over an index of them).

A native manifest can declare `dynamic_streams`, an experimental feature that makes one
stream for each item of a list (see [example 16](../reference/clyote-manifest.md#16-dynamic-streams-experimental)).
Discovery lists those streams, and a selected stream whose item the list no longer holds is
reported, not dropped: the load stops with `CLY-STREAM-DYNAMIC-INSTANCE-MISSING` at the place of
the stream in the Pipeline's `streams`. Restore the item, or take the stream out of `streams`.

## Choose streams and sync modes

`clyote create pipeline` creates the repository, vendors the manifest and writes one
Pipeline document. It only accepts static streams and never contacts the source. See the
[CLI reference](../reference/cli.md#clyote-create-pipeline).

The commands below use the manifest `shop`, of an example shop with the streams `orders`, `customers` and `products`,
at `./pipelines-repo/manifests/shop/manifest.yaml`. Only `orders` can be read incrementally. A manifest of your own
goes in that place; [the example's manifest](../examples/shop-transform/manifests/shop/manifest.yaml) is one to copy.

```sh
# every stream, full refresh
clyote create pipeline shop --source shop \
  --destination local --destination-value path=/var/lib/clyote/shop \
  --destination-value format=parquet --dir ./pipelines-repo --all --yes

# incremental where supported, full refresh elsewhere
clyote create pipeline shop-incremental --source shop \
  --destination gcs --destination-value bucket=example-bucket \
  --destination-value format=parquet --dir ./pipelines-repo \
  --all --mode incremental --yes

# named streams, each with its own mode
clyote create pipeline selected --source shop \
  --destination local --destination-value path=/var/lib/clyote/selected \
  --destination-value format=parquet --dir ./pipelines-repo \
  --stream products --stream orders:incremental --source-value page_size=50 --yes

clyote validate pipeline ./pipelines-repo/pipelines/selected/pipeline.yaml
```

In the second Pipeline `customers` and `products` can only be read in full, so they are written with
`write_mode: overwrite`: each run replaces their rows, and the other streams are appended. A destination with
one write mode for a whole Pipeline, such as a database or DuckDB, takes only the streams that can read
only what is new, and the command prints the one that makes a Pipeline of the others.

An unknown name or unsupported mode is refused before any files are installed.
`--source-value` and `--destination-value` accept non-secret `NAME=VALUE` pairs. A secret is
given only as a reference, with `--source-secret` or `--destination-secret`; the command never
reads or writes its value.

On a terminal, `clyote create pipeline` asks for each required value no flag gave (with
`--interactive`, for the optional ones without a default too) and prints the equivalent flags
command; without a terminal, or with `--yes`, it never asks and names every missing value with
its flag.

`list streams` and `sample` apply the same selection checks as `validate`:
an undeclared or duplicate stream, or an incompatible sync mode, fails with a
`CLY-STREAM-*` or `CLY-SYNC-MODE-*` code before any request.
