# Windows operator commands

These examples use PowerShell and native Windows x86_64 executables for
`clyote`, `clyote-transform`, `clyote-enrich`, and `clyote-ops`. Set the paths to your binaries
and pipeline documents. The call operator `&` runs an executable stored in a
variable, including when its path contains spaces. Native Windows builds and
these commands have not yet been verified by the platform CI; use the supported
WSL/Linux path for production until they have been validated.

```powershell
$bin = 'C:\Clyote Tools\bin'
$clyote = Join-Path $bin 'clyote.exe'
$clyoteTransform = Join-Path $bin 'clyote-transform.exe'
$clyoteEnrich = Join-Path $bin 'clyote-enrich.exe'
$ops = Join-Path $bin 'clyote-ops.exe'

$repo = 'C:\Clyote Projects'
$raw = Join-Path $repo 'pipelines\pokemon\pipeline.yaml'
$project = Join-Path $repo 'pipelines\pokemon-transform\pipeline.yaml'
$enrich = Join-Path $repo 'pipelines\surveys-enriched\pipeline.yaml'
```

For fields that accept native file paths, use YAML single quotes around Windows
paths containing backslashes, such as an `extra_ca_file` of
`'C:\Clyote Projects\certs\private.pem'`. Keep GCS object prefixes and
secret references slash-delimited. The local directory destination currently
requires a slash-rooted namespace and does not accept native Windows drive or
UNC paths, including paths resolved from a relative destination path. Use a GCS
destination for the native examples. If you have a local secrets file, set
`CLYOTE_LOCAL_SECRETS_FILE` to its path. To set the instance memory used for sizing
estimates, set `CLYOTE_INSTANCE_MEMORY_BYTES` in the current PowerShell session.

```powershell
$env:CLYOTE_LOCAL_SECRETS_FILE = Join-Path $repo 'secrets.json'
$env:CLYOTE_INSTANCE_MEMORY_BYTES = '536870912'
```

Windows has no Linux cgroup or peak RSS probe. The explicit instance memory
value is decimal bytes and is used for sizing estimates. For GCS or managed
enrichment, configure the credentials and access required by the pipeline.

## Validate and run

```powershell
& $clyote validate --pipeline $raw
& $clyote run --pipeline $raw --idempotency-key 'pokemon-2026-11-28' --json
$runExit = $LASTEXITCODE

& $clyoteTransform validate --pipeline $project
& $clyoteTransform run --pipeline $project --idempotency-key 'pokemon-transform-2026-11-28' --json

& $clyoteEnrich validate --pipeline $enrich
& $clyoteEnrich plan --pipeline $enrich --json
& $clyoteEnrich run --pipeline $enrich --idempotency-key 'calls-2026-11-28' --json
```

Run validation successfully before starting the corresponding run. `clyote-enrich plan`
estimates calls and cost. `clyote-enrich run` can incur provider charges. Use a new
idempotency key for a new logical run and reuse the original key when retrying it.
Capture `$LASTEXITCODE` immediately after each native command when scripting.
During a foreground run, press Ctrl+C in its console to request cooperative
cancellation. A run that completes cancellation reports exit code `4`.
`Stop-Process` forcibly terminates a process, so use Ctrl+C when you need the
run to record its cancellation.

The companions are their own executables: run `clyote-transform` and
`clyote-enrich` directly, or through `clyote transform` and `clyote enrich`,
which start the executable beside `clyote` and wait for it (on Windows the
process is not replaced, and this path is not exercised by the test suite).
`clyote serve` and the MCP server find the companions in the directory of the
running executable; set the override variables if the executables live elsewhere.

```powershell
$env:CLYOTE_TRANSFORM_BIN = $clyoteTransform
$env:CLYOTE_ENRICH_BIN = $clyoteEnrich
& $clyoteTransform validate --pipeline $project
& $clyoteEnrich validate --pipeline $enrich
```

## Inspect runs and preview cleanup

For a GCS pipeline, set the bucket and pipeline ID from the configuration
and copy the run ID from the JSON run result. Include `--prefix` on both
inspection commands if the destination sets a prefix.

```powershell
$pipeline = 'PIPELINE_FILE'
$runId = '00000000-0000-0000-0000-000000000001'

& $clyote status --pipeline $pipeline --run-id $runId --json
& $ops history audit --pipeline $pipeline --json
& $ops gc --pipeline $raw --json
```

Garbage collection lists candidates by default; it deletes nothing without
`--delete`.

If you use a DuckDB destination, use executables built with the `duckdb`
feature. For dynamically linked executables, copy the matching Windows x86_64
`duckdb.dll` into the executable directory before running them. Pass the DuckDB
Pipeline document to `--pipeline`:

```powershell
& $clyote status --pipeline $pipeline --run-id $runId --json
& $ops history audit --pipeline $pipeline --json
```

See the [CLI reference](cli.md#exit-codes) for process exit codes.
