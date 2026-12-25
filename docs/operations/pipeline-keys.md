# Give a pipeline its keys

A Pipeline never holds a key. Under `secrets` it holds a reference that says where to read it, and `validate`
refuses anything else there (`CLY-SECRET-REFERENCE-INVALID`), as it refuses a key pasted under `config`
(`CLY-INLINE-SECRET`). `validate` needs no key at all.

Before its first request, a command looks at every `env:` reference it is going to read, names all that have no
value in one message, and sends nothing:

| Command | What it needs |
| --- | --- |
| `run`, `repair` | The source, the destination, the key of `protect`, and the model key and destination of each stage that runs. |
| `check` | What it reaches: the source and `protect`, the destination, the model key of each enrich stage and, with `--notify`, the addresses of `notify`. |
| `sample` | The source and the key of `protect`. It writes to no destination and asks for none of its secrets. |
| `list streams`, `infer schema`, `detect pagination` | The source. |

A variable that holds only spaces or line breaks counts as missing. A Pipeline that leaves a credential of the
authentication out of `secrets` is refused with the name of the field (`CLY-SECRET-REFERENCE-REQUIRED`), and so is
a `basic` password that `config_schema` declares: a manifest for an API that takes no password leaves `password`
out.

A reference of a secret store is read when it is needed; one that cannot be read is named, with the cause. A key
that holds a character a header cannot carry, such as a line break or an accented letter, is refused before the
request that would send it, by the name of its secret.

| Where the pipeline runs | Reference | Where the key lives |
| --- | --- | --- |
| Your machine | `env:ORDERS_API_KEY` | A variable, or the `.env` of the project. |
| Google Cloud | `projects/<project>/secrets/<secret>/versions/<version>` | Secret Manager. |
| AWS | `awssm:<region>/<secret>` | Secrets Manager. |

## On your machine

`clyote create pipeline` writes the reference of a required secret you did not give, `env:<MANIFEST>_<FIELD>`,
and says which variables to set:

```yaml
extract:
  source:
    manifest: orders-api
    secrets:
      api_token: env:ORDERS_API_API_TOKEN
```

Set the variable, or write it in the `.env` of the project, the folder that holds `pipelines/`:

```sh
ORDERS_API_API_TOKEN="made-up-value"
```

```sh
chmod 600 .env
clyote check orders
```

`create pipeline` lists `.env` in the project's `.gitignore`. Only the names the Pipeline references are read, a
variable that is set wins, and `serve` never reads the file. While the run's state is not on this machine, the
file is read only with `--dotenv`, so that test keys on a laptop do not move shared cursors by accident. The
rules are in [secrets from `.env`](../reference/cli.md#secrets-from-env).

## In the cloud

A deployed run has no `.env`. Give it a reference to the secret store of the platform, or an `env:` reference
and let the platform set the variable.

**Google Cloud Secret Manager**, in the default build:

```yaml
extract:
  source:
    manifest: orders-api
    secrets:
      api_token: projects/example-project/secrets/orders-api-token/versions/latest
```

The identity of the run needs `roles/secretmanager.secretAccessor` on each secret it reads.

**AWS Secrets Manager** is read by the release archives and images (the `aws-secrets` feature in a build of your own), and
has never run against the live service. The reference is `awssm:<region>/<secret>`, and the identity of the run
needs `secretsmanager:GetSecretValue`. See
[AWS Secrets Manager references](deployment-contract.md#aws-secrets-manager-references).

## When a key expires

A secret that expires can say when. Write a block of `from`, the reference, and `expires_on`:

```yaml
extract:
  source:
    manifest: orders-api
    secrets:
      api_token:
        from: env:ORDERS_API_API_TOKEN
        expires_on: "2027-03-15"
```

Or say it when you create the pipeline, with `--source-secret-expires api_token=2027-03-15`
(`--destination-secret-expires` for the destination).

From 14 days before the date, or the `secrets.expiry_notice_days` of
[`settings.yaml`](deployment-contract.md#shared-settings-settingsyaml), `validate`, `check`, `sample` and `run` warn, once for each such secret:

```text
Warning: api_token expires in 9 days (pipeline orders)
```

A log reader gets the event `clyote_secret_expiring` with severity `WARNING`, the secret's name, the date and the
days left. With an OpenTelemetry endpoint set, all four export it, as they export their other events. Days are
counted in UTC. The date is a notice only: the exit code does not change, and after it the run still tries. A 401
then adds that the key has probably expired.
`show pipeline` lists the dates.

A Clyote older than this form refuses such a file with `CLY-SECRET-REFERENCE-INVALID`: upgrade every place that
runs the Pipeline before you add a date.

## What an agent sees over MCP

An agent writes both the name of a reference and the address the key is sent to, and text it reads can lead it.
So the MCP server uses only the keys you list when you start or install it, whether they are variables of your
shell or lines of the project's `.env`:

```sh
clyote mcp install claude --project --secret-env ORDERS_API_API_TOKEN
```

- A name that is not listed is refused before any request. The message says to add `--secret-env NAME`, in the
  same words whether or not your `.env` holds the name.
- A variable that is set wins over the `.env`. A value has at least 6 bytes, so that it can be masked.
- Names and references, never a value. `create_pipeline` returns the references still to fill as
  `references_to_fill`, and a refused request names the secrets the source used and their references.
- See [the MCP server](mcp.md) for what a listed secret can and cannot be protected from.
