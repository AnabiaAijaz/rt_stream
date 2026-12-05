# rt-stream

A real-time pipeline: page-view events are put on a Kinesis stream, and two
Flink SQL jobs each read them by polling the stream and write them to an
[Apache Paimon](https://paimon.apache.org) table in S3, in the warehouse at
`s3://<bucket>/paimon`, in its `rt_stream` database:

| Job   | Output (Paimon table)      | What it writes                                     |
|-------|----------------------------|----------------------------------------------------|
| `raw` | `rt_stream.page_views`     | Every record exactly as it was put, as bytes (`data`), in an append-only table |
| `agg` | `rt_stream.page_views_agg` | Page views per postcode per 1-minute event-time window, in a primary-key table whose aggregation merge engine sums `pageviews` per key |

The `raw` job doesn't parse records: Flink's `raw` format passes each record's
bytes through unchanged. Malformed records are kept as they were sent. The
`agg` job parses the JSON and skips
records it can't read, and events stamped more than 10 s after Kinesis received
them (from the future). It uses no watermark: it writes a count of 1 for each
event to the event's window, and the merge engine adds them up, so a late event
still counts in its window.

Locally, Kinesis and S3 come from [LocalStack](https://github.com/localstack/localstack),
and Flink runs as a JobManager and a TaskManager in Docker. The same commands
also work against a real AWS account (see [Running on AWS](#running-on-aws)).

## Requirements

- Docker with the Compose plugin (`docker compose`)
- GNU Make, `curl`, `python3` and `envsubst` (from `gettext`)

Terraform, the AWS CLI, Maven, Flink and the test tools all run in containers,
so you don't need to install them.

## Quick start (local)

Run these from the repo root:

```sh
make tf-apply        # start LocalStack; create the stream and bucket
make flink-run       # start Flink if it isn't running (building its image takes a few minutes the first time), then submit both jobs
make generate-data   # put 10 random events every 5 s until Ctrl-C
make read-s3         # show the newest rows of the jobs' Paimon tables
```

The jobs commit what they've written (a Paimon snapshot) on each checkpoint
(every 30 s). A window's count in `page_views_agg` grows with each checkpoint
as its events arrive.

Checkpoints are saved in the same bucket, under `checkpoints/raw/` and
`checkpoints/agg/`, so they outlive the jobs and the Flink cluster. Each
`make flink-run` resumes a job from its latest checkpoint, so it picks up where
it left off; a job with no checkpoint yet reads the stream from the start.

Flink's web UI is at <http://localhost:8081>, and LocalStack runs at
<http://localhost:4566>.

## Common tasks

| Command | What it does |
|---------|--------------|
| `make help` | List every target |
| `make generate-data N=50 INTERVAL=2` | Change the batch size and interval; `ROUNDS=3` stops after 3 batches, `MAX_DELAY=60` sets how far back (s) event timestamps go |
| `make read-s3 TABLE=page_views_agg LIMIT=20` | Show one table only. `TABLE=page_views` shows the records exactly as they were put on the stream |
| `make read-s3 SQL='SELECT postcode, sum(pageviews) FROM page_views_agg GROUP BY 1'` | Run your own DuckDB query over the output. Each table is exported from its latest snapshot (with pypaimon) to `local-run/build/s3/<table>.parquet` first. `page_views` skips records that aren't JSON objects; the table keeps them |
| `make put DATA='not json'` | Put a single record, e.g. a malformed one |
| `make flink-run-raw` / `make flink-run-agg` | Submit only one job |
| `make flink-run RESTORE=none` | Start the jobs fresh, from the start of the stream, instead of from their latest checkpoints |
| `make flink-logs` | Follow the JobManager and TaskManager logs |
| `make test` | Run the integration tests (about 1 minute); needs both jobs running. `ARGS='-k raw'` passes options to pytest |

Each folder has its own Makefile with the same target names, and handles its
own dependencies (e.g. `tf-apply` starts LocalStack, and `flink-run` writes the
job SQL and starts Flink). The root Makefile just runs each target in its folder,
so `make -C <folder> <target>` works too, and `make -C <folder> help` lists a
folder's targets:

- `local-run/`: LocalStack, test data and reading the Paimon tables
- `infra/`: Terraform
- `app/`: the Flink image, compose services and job SQL
- `tests/`: integration tests

## Changing things

- **Job SQL:** edit `app/sql/*.sql.tmpl`, then run `make flink-run` again. It
  fills in the templates (writing `app/build/`) and submits the jobs. Cancel
  the old jobs first, in the UI, or with `make flink-restart`. The jobs resume
  from their checkpoints; if a change no longer fits a job's saved state, the
  job fails to start. Run `make flink-run RESTORE=none` to start it fresh: it
  then reads the whole stream again, so it writes some output a second time
  (`page_views` gets the records again, and `page_views_agg` adds the counts
  again to the windows it already has).
- **Table definitions:** each job creates its table if it doesn't exist
  (`CREATE TABLE IF NOT EXISTS`), so a change to one only applies to a new
  table: delete `s3://<bucket>/paimon/rt_stream.db/<table>/` (or use
  `ALTER TABLE` for what Paimon allows), then start the job fresh.
- **Flink, Hadoop, Paimon or connector versions:** they're set at the top of
  `app/Makefile`. `make flink-restart` rebuilds the image with them.
- **Stream or bucket names:** they're set in `common.mk` and
  `env/*.mk`. You can override them on the command line, e.g.
  `make tf-apply STREAM_NAME=other`.

## Stopping and cleaning up

```sh
make flink-stop        # stop and remove the Flink containers (running jobs stop with them; flink-run resumes them)
make localstack-down   # stop LocalStack; its streams and buckets are not kept
make flink-clean       # also remove the Flink image and the generated SQL
make clean             # all of the above, plus the images and files the project built
```

`make clean` only removes local things, whatever the TARGET, so resources on
AWS and their Terraform state are left alone (remove them with
`make tf-destroy TARGET=aws`). It does remove LocalStack's Terraform state. Images the
project pulls, such as LocalStack's and Terraform's, stay cached. Start again
with `make tf-apply flink-run`.

LocalStack doesn't keep its data between restarts, checkpoints included. After
`make localstack-up`, run `make tf-apply` and `make flink-run` again; the jobs
start fresh.

LocalStack's Kinesis can fall behind the real clock (seen after the computer
slept), stamping records as received in the past. The `agg` job then takes
every event for one from the future and skips it, so `page_views_agg` stays
empty. Start everything again with
`make flink-stop localstack-down tf-apply flink-run`.

## Running on AWS

Add `TARGET=aws` to each command (settings are in `env/aws.mk`). Use a bucket
name that's unique across all of AWS:

```sh
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_SESSION_TOKEN=...
# or, with a profile: eval "$(aws configure export-credentials --format env)"

make tf-apply      TARGET=aws S3_BUCKET=my-unique-bucket   # asks before applying
make flink-restart TARGET=aws S3_BUCKET=my-unique-bucket   # the containers take the S3 settings at start
make flink-run     TARGET=aws S3_BUCKET=my-unique-bucket
```

- **Credentials:** the Flink containers only receive the `AWS_ACCESS_KEY_ID`,
  `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` variables, so export them
  before starting Flink.
- **Cost:** Kinesis bills per shard-hour even when idle. Remove
  everything with `make tf-destroy TARGET=aws S3_BUCKET=my-unique-bucket` when
  you're done.
