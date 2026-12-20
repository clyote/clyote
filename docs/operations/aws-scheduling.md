# Scheduling on AWS (documented from the contract, not run)

This page says how to schedule `clyote run` on AWS. **Nothing here was run.** No file in this repository creates AWS resources: the ECS Fargate templates were removed before any client used them ([ADR 50-3](../decisions/ADR-50-3-aws-azure-serverless-contracts.md)), and the JSON fragments below are written from the Clyote contract ([Orchestrators](orchestrators.md)) and from memory of the AWS documentation. Every statement about an AWS product is **unverified**: check it against the AWS documentation before you rely on it.

The `s3` destination is **Emulator-tested** and has never run against Amazon S3 ([S3 destination](../reference/destinations/s3.md)). `awssm:` references to Secrets Manager need a build with the `aws-secrets` feature, which has never run against the live service ([deployment contract](deployment-contract.md#aws-secrets-manager-references)); otherwise give secrets as `env:` references and let the task definition inject them as environment variables.

## What the released image does not give an AWS deployment

Two things the examples below depend on are not in the release image, and this page does not hide them.

- **A build with the `s3` feature.** The release image is the default build (`http`, `gcs`, `localfs`, `secrets`, `otel-otlp`: see [build features](build-features.md)). It has no `s3` destination, so a pipeline with `type: s3` is refused with `CLY-TYPE-NOT-COMPILED`. Build your own image with `CLYOTE_FEATURES` naming the features of `clyote` you need (it replaces the defaults, so list `localfs` and `otel-otlp` too if you want them; for example `http,s3,localfs`, and `aws-secrets` for `awssm:`), as in [the deployment contract](deployment-contract.md#image). `clyote-ops` takes its own list, `CLYOTE_OPS_FEATURES`. The same feature opens an `s3://` stream of a `files` source.
- **A pipeline document it can read.** `--pipeline` takes a file path, a bare name that resolves under `CLYOTE_CONFIG_DIR`, or a `gs://` object of the bundle that a Cloud Storage control path reads ([external configuration](clyote-config-outside-image.md)). It does **not** take an `s3://` URI: since 0.1.9 an `s3://` or `az://` prefix is a place a `files` *source* reads its input from, which is a different thing from where the pipeline document is read, and nothing in `clyote` fetches a pipeline document from Amazon S3. Put the bundle where the container finds it as a file: bake it into your own image layer on top of the build above (the example below), or mount it from a volume you populate (unverified on ECS: how a volume is mounted and populated).

## The shape: EventBridge Scheduler to an ECS Fargate task

One scheduled call starts one Fargate task that runs `clyote run` once and exits.

- **Image.** Your own image (see above), built from `deploy/Dockerfile`. Its entrypoint is `tini -- clyote`, so the container override is the argument list, not a command that starts with `clyote`.
- **Key.** Use the scheduler's context attribute for the schedule time, so the key is stable for one occurrence and for a scheduler retry of it: `eventbridge:<aws.scheduler.scheduled-time>` (unverified: the attribute name and its format; a key is 1 to 128 characters of `[A-Za-z0-9._:-]`, so check that the rendered time contains no other character, for example a `+`).
- **Retry.** A failure is final for its key. Do not give the schedule a retry policy that starts the task again with the same key unless you want the stored failure back. Leave the scheduler's retry at its default only if a re-delivery of one occurrence is acceptable; it is, for an incremental stream with a cursor (the same key returns the stored outcome), and it is a stored failure for a failed run.
- **Cancel.** A stopped task receives SIGTERM, then SIGKILL after the container's `stopTimeout` (unverified: 30 seconds by default, longer values allowed). Give Clyote 30 seconds so it can record `cancelled`.
- **Result.** The task returns an exit status and no JSON. Read the outcome with `clyote status --pipeline <file> --run-id <id>` (see [Orchestrators](orchestrators.md#run-id-and-keys) for how to compute the id).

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

The pipeline reads the secret as `env:SOURCE_API_TOKEN`. The task definition injects it; a default build does not call Secrets Manager.

The bundle is in the image, not in a bucket. A derived image adds it as a layer; the folder layout is the one `clyote pipeline create` writes (`pipelines/<id>/pipeline.yaml` beside `manifests/<id>/manifest.yaml`), under `config/` of the configuration root:

```dockerfile
# Example only, not built. <your-clyote-image> is the image you built with the s3 feature.
FROM <your-clyote-image>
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
          "--pipeline", "/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml",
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
              "Command.$": "States.Array('run', '--pipeline', '/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml', '--idempotency-key', States.Format('sfn-{}', $$.Execution.Name), '--json')"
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
