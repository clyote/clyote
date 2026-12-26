# Pipelines

Next steps:

1. Review the values and secret references in `pipelines/`.
2. Run `clyote validate pipeline <id>`.
3. Commit this repository, including `product.lock`, schemas and `manifests/`.

Before running a pipeline, set the secrets it references as environment variables or as `NAME=value` lines of `.env`, which Git ignores. With a destination that keeps the state of its runs elsewhere (a database or a bucket), `.env` is read only when asked: `clyote run <id> --dotenv`.
