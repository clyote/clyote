# Scheduling on AWS (documented from the contract, not run)

This page says how to schedule `clyote run` on AWS. **Nothing here was run.** No file in this repository creates AWS resources: the ECS Fargate templates were removed before any client used them ([ADR 50-3](../decisions/ADR-50-3-aws-azure-serverless-contracts.md)), and the JSON fragments below are written from the Clyote contract ([Orchestrators](orchestrators.md)) and from memory of the AWS documentation. Every statement about an AWS product is **unverified**: check it against the AWS documentation before you rely on it.

The `s3` destination is **Emulator-tested** and has never run against Amazon S3 ([S3 destination](../reference/destinations/s3.md)). `awssm:` references to Secrets Manager, which the release image reads, have never run against the live service ([deployment contract](deployment-contract.md#aws-secrets-manager-references)); otherwise give secrets as `env:` references and let the task definition inject them as environment variables.

## Publish the project, then run it by name

The task takes the Pipeline from a bucket that you publish to from your machine: no image layer and no upload by hand. [Published versions](clyote-config-outside-image.md#publish-a-version) are experimental, and in Amazon S3 they were tried only against an emulator.

1. On your machine, in the folder of the project:

   ```sh
   clyote publish config --to=s3://<config-bucket>
   ```

2. In the task definition below, set the variable and use the plain release image:

   ```json
   {"name": "CLYOTE_CONFIG_LOCATION", "value": "s3://<config-bucket>"}
   ```

   `CLYOTE_CONFIG_DIR` is not needed. Set `AWS_REGION` when the bucket is not in `us-east-1`.

3. Give the command of the task the name of the Pipeline, here `orders`: `["run", "orders", "--json"]`, with `--idempotency-key` as below.

4. Give the rights:

   | Who | Needs |
   |---|---|
   | The task role | `s3:GetObject` on `<config-bucket>/_clyote/config/*`; on the destination bucket, what the run reads and writes, with `[<prefix>/]_clyote/location/<pipeline id>/`, which every run reads. |
   | Whoever publishes | `s3:GetObject` and `s3:PutObject` on `<config-bucket>/_clyote/config/*`. |
   | Both | `s3:ListBucket` on the bucket: without it S3 answers a missing object as a refused one. |

The next task reads what you published last: register no new task definition. A Pipeline with a `local` or `duckdb` destination cannot run from a published version: name a bucket or a database in it first.

The second way is to upload the documents yourself, or to bake them into an image, as the rest of this page does.

## What the released image does not give an AWS deployment

The release image has the `s3` destination, `s3://` streams of a `files` source and `awssm:` references. It does not hold your pipeline document, which the task has to be able to read.

- **A pipeline document it can read.** The pipeline argument takes a file path, a bare name that resolves under `CLYOTE_CONFIG_DIR`, or a `gs://`, `s3://` or `az://` address of a bundle ([external configuration](clyote-config-outside-image.md)). On AWS, put the bundle under `_clyote/config/` of an S3 bucket and give the task role `s3:GetObject` on it. Reading the bundle from Amazon S3 is experimental: it was tried only against an emulator. You can also bake the bundle into your own image layer on top of the release image (the example below), or mount it from a volume you populate (unverified on ECS: how a volume is mounted and populated).

A [`settings.yaml`](deployment-contract.md#shared-settings-settingsyaml) with the defaults your Pipelines share goes to `_clyote/config/settings.yaml` of that bucket, or into the image layer beside `pipelines/`. With `s3:GetObject` alone, S3 answers a missing object and a refused one alike: the run warns and goes on without the file, except for a Pipeline with an `enrich` stage and no `CLYOTE_TOKEN_LIMIT`, which stops. Grant `s3:ListBucket` on the bucket as well: a missing object is then skipped without a warning, and a warning means the file is there and was not read, so its token limit and notify targets do not apply.

## The shape: EventBridge Scheduler to an ECS Fargate task

One scheduled call starts one Fargate task that runs `clyote run` once and exits.

- **Image.** The release image with your bundle in a layer on top of it (the example below). Its entrypoint is `tini -- clyote`, so the container override is the argument list, not a command that starts with `clyote`.
- **Key.** Use the scheduler's context attribute for the schedule time, so the key is stable for one occurrence and for a scheduler retry of it: `eventbridge:<aws.scheduler.scheduled-time>` (unverified: the attribute name and its format; a key is 1 to 128 characters of `[A-Za-z0-9._:-]`, so check that the rendered time contains no other character, for example a `+`).
- **Retry.** A failure is final for its key. Do not give the schedule a retry policy that starts the task again with the same key unless you want the stored failure back. Leave the scheduler's retry at its default only if a re-delivery of one occurrence is acceptable; it is, for an incremental stream with a cursor (the same key returns the stored outcome), and it is a stored failure for a failed run.
- **Cancel.** A stopped task receives SIGTERM, then SIGKILL after the container's `stopTimeout` (unverified: 30 seconds by default, longer values allowed). Give Clyote 30 seconds so it can record `cancelled`.
- **Result.** The task returns an exit status and no JSON. Read the outcome with `clyote show run <id> --pipeline <file>` (see [Orchestrators](orchestrators.md#run-id-and-keys) for how to compute the id).

### Task definition fragment

```json
{
  "family": "clyote-sync",
  "requiresCompatibilities": ["FARGATE"],
  "networkMode": "awsvpc",
  "cpu": "256",
  "memory": "512",
  "executionRoleArn": "arn:aws:iam::123456789012:role/clyote-execution",
  "taskRoleArn": "arn:aws:iam::123456789012:role/clyote-task",
  "containerDefinitions": [
    {
      "name": "clyote",
      "image": "ghcr.io/clyote/clyote:<version>@sha256:<image-digest>",
      "essential": true,
      "stopTimeout": 30,
      "readonlyRootFilesystem": true,
      "user": "65532:65532",
      "environment": [
        {"name": "CLYOTE_INSTANCE_MEMORY_BYTES", "value": "536870912"},
        {"name": "CLYOTE_CONFIG_DIR", "value": "/etc/clyote"}
      ],
      "secrets": [
        {"name": "SOURCE_API_TOKEN", "valueFrom": "arn:aws:secretsmanager:us-east-1:123456789012:secret:clyote-source-token"}
      ],
      "logConfiguration": {
        "logDriver": "awslogs",
        "options": {
          "awslogs-group": "/clyote/sync",
          "awslogs-region": "us-east-1",
          "awslogs-stream-prefix": "clyote"
        }
      }
    }
  ]
}
```

The pipeline reads the secret as `env:SOURCE_API_TOKEN`. The task definition injects it, and `clyote` does not call Secrets Manager for an `env:` reference.

The bundle is in the image, not in a bucket. A derived image adds it as a layer; the folder layout is the one `clyote create pipeline` writes (`pipelines/<id>/pipeline.yaml` beside `manifests/<id>/manifest.yaml`), under `config/` of the configuration root:

```dockerfile
# Example only, not built. The release image, by digest.
FROM ghcr.io/clyote/clyote@sha256:<image-digest>
COPY --chown=65532:65532 bundle/ /etc/clyote/config/
```

With `CLYOTE_CONFIG_DIR=/etc/clyote`, the bare name `example-pipeline` resolves to `/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml`; the scheduler input below spells the path out. Pin the pipeline with `CLYOTE_PIPELINE_CONFIG_SHA256` as the [deployment contract](deployment-contract.md#environment-variables) says. The root filesystem is read-only in this fragment: give the task a writable `/tmp` (unverified on ECS: a bind-mount volume in the task definition), because Clyote writes its spill and snapshots there ([Kubernetes deployment](kubernetes.md)).

### Scheduler input

The `Input` of an EventBridge Scheduler target for `ecs:RunTask` (unverified shape) carries the container override. Only the arguments change; the context attribute fills the key:

```json
{
  "Cluster": "arn:aws:ecs:us-east-1:123456789012:cluster/clyote",
  "TaskDefinition": "clyote-sync",
  "LaunchType": "FARGATE",
  "NetworkConfiguration": {
    "AwsvpcConfiguration": {"Subnets": ["subnet-0123456789abcdef0"], "AssignPublicIp": "DISABLED"}
  },
  "Overrides": {
    "ContainerOverrides": [
      {
        "Name": "clyote",
        "Command": [
          "run",
          "/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml",
          "--idempotency-key", "eventbridge:<aws.scheduler.scheduled-time>",
          "--json"
        ]
      }
    ]
  }
}
```

### Alarm on a failed task

An EventBridge rule on the event "ECS Task State Change" with `lastStatus` `STOPPED` and a container `exitCode` other than `0` can notify an SNS topic (unverified: the event fields). The exit code tells the cause: `2` refused input (change the pipeline), `3` failed or `pipeline_active`, `4` cancelled, `101` panic.

```json
{
  "source": ["aws.ecs"],
  "detail-type": ["ECS Task State Change"],
  "detail": {
    "clusterArn": ["arn:aws:ecs:us-east-1:123456789012:cluster/clyote"],
    "lastStatus": ["STOPPED"],
    "containers": {"exitCode": [{"anything-but": 0}]}
  }
}
```

## Step Functions: wait, catch and retry on the exit code

A state machine with the `ecs:runTask.sync` integration waits for the task and can branch on the container exit code, which makes it the AWS counterpart of the [Google Workflows](orchestrators.md#google-workflows) example. Unverified: the integration's name, how the exit code reaches the error handler, and the field names below.

```json
{
  "StartAt": "RunClyote",
  "States": {
    "RunClyote": {
      "Type": "Task",
      "Resource": "arn:aws:states:::ecs:runTask.sync",
      "Parameters": {
        "Cluster": "arn:aws:ecs:us-east-1:123456789012:cluster/clyote",
        "TaskDefinition": "clyote-sync",
        "LaunchType": "FARGATE",
        "NetworkConfiguration": {
          "AwsvpcConfiguration": {"Subnets": ["subnet-0123456789abcdef0"], "AssignPublicIp": "DISABLED"}
        },
        "Overrides": {
          "ContainerOverrides": [
            {
              "Name": "clyote",
              "Command.$": "States.Array('run', '/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml', '--idempotency-key', States.Format('sfn-{}', $$.Execution.Name), '--json')"
            }
          ]
        }
      },
      "Retry": [],
      "Catch": [{"ErrorEquals": ["States.ALL"], "Next": "Failed"}],
      "End": true
    },
    "Failed": {"Type": "Fail", "Error": "ClyoteFailed"}
  }
}
```

`"Retry": []` is deliberate: a state-machine retry reuses the key and returns the stored failure. Retry by starting a new execution, which has a new name and so a new key.

## Lambda

A plain Lambda container image needs the Lambda runtime interface, so `clyote` cannot be its entrypoint. Two options, neither provided here:

1. **A launcher function** that calls `ecs:RunTask` with a client token, as ADR 50-3 states. This is the recommended use of Lambda.
2. **`clyote serve` behind a Lambda web adapter** on the loopback address (unverified: the adapter's behaviour, a 15-minute ceiling, and scratch limits). This is a new deployment target and needs a measured proof first.

## What this page does not cover

No Terraform for AWS is restored in this release. No live run was made against ECS, EventBridge, Step Functions or Amazon S3.
