"""Shared setup for the integration tests of the Flink jobs.

The tests run against the pipeline as deployed: the Kinesis stream, its EFO
consumers and the bucket (make tf-apply), and both Flink jobs running on the
local cluster (make flink-run). They put records tagged with postcodes unique to
the run and look for them in the jobs' S3 output, so other data on the stream
doesn't disturb them. Settings come from the environment (see tests/Makefile).
"""
import io
import json
import logging
import os
import time
import urllib.request
from datetime import datetime, timezone

import boto3
import pyarrow.parquet as pq
import pytest

log = logging.getLogger("it")
logging.getLogger("botocore").setLevel(logging.WARNING)  # no "Found credentials..."

STREAM = os.environ["STREAM_NAME"]
BUCKET = os.environ["S3_BUCKET"]
REGION = os.environ.get("AWS_REGION", "us-east-1")
CONSUMERS = {"raw": os.environ["RAW_CONSUMER_NAME"], "agg": os.environ["AGG_CONSUMER_NAME"]}
FLINK_REST = os.environ.get("FLINK_REST", "http://localhost:8081")

# pipeline.name of each job (app/sql/*.sql.tmpl)
JOB_NAMES = {"raw": "rt-stream-raw", "agg": "rt-stream-agg"}

# Output reaches S3 when a checkpoint completes. The tests trigger one before
# each look (see S3Table), so it normally shows up within seconds.
OUTPUT_TIMEOUT = 60


# --- Flink -------------------------------------------------------------------

def flink_get(path):
    with urllib.request.urlopen(FLINK_REST + path, timeout=10) as resp:
        return json.load(resp)


def flink_post(path, body=None):
    req = urllib.request.Request(FLINK_REST + path, data=json.dumps(body or {}).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)


def checkpoint(job_id, timeout=30):
    """Take a checkpoint of the job now and wait for it; the filesystem sinks
    commit their files to S3 when one completes. Returns whether it did."""
    try:
        request_id = flink_post(f"/jobs/{job_id}/checkpoints")["request-id"]
        deadline = time.time() + timeout
        while time.time() < deadline:
            result = flink_get(f"/jobs/{job_id}/checkpoints/{request_id}")
            if result["status"]["id"] == "COMPLETED":
                return "failure-cause" not in (result.get("operation") or {})
            time.sleep(0.2)
    except OSError as e:  # e.g. another checkpoint is still running: try again later
        log.info("checkpoint of %s not taken: %s", job_id, e)
    return False


def running_jobs():
    """{pipeline name: [job ids]} of the RUNNING jobs."""
    jobs = {}
    for job in flink_get("/jobs/overview")["jobs"]:
        if job["state"] == "RUNNING":
            jobs.setdefault(job["name"], []).append(job["jid"])
    return jobs


def num_restarts(job_id):
    metrics = flink_get(f"/jobs/{job_id}/metrics?get=numRestarts")
    return int(metrics[0]["value"]) if metrics else 0


# --- Kinesis -----------------------------------------------------------------

def payload(rec):
    """The bytes put for a record: dicts are sent as JSON, bytes as-is."""
    return rec if isinstance(rec, bytes) else json.dumps(rec).encode()


def put_records(kinesis, records):
    """Put records (see payload) in order, in one call."""
    entries = [{"Data": payload(rec), "PartitionKey": str(i)} for i, rec in enumerate(records)]
    resp = kinesis.put_records(StreamName=STREAM, Records=entries)
    assert resp["FailedRecordCount"] == 0, resp


# --- S3 output ---------------------------------------------------------------

def read_parquet(body):
    return pq.read_table(io.BytesIO(body)).to_pylist()


def read_raw(body):
    """Records of a raw-format file: each payload as put, ended by a newline."""
    return [{"data": line} for line in body.split(b"\n")[:-1]]


class S3Table:
    """Rows of one sink table (a folder of dt=... partitions of files that
    `read` turns into rows: read_parquet or read_raw).

    Only files written since `since` (epoch seconds) are read, each once.
    Each read first checkpoints `job_id`, the job writing the table, so what
    it has processed so far is committed.
    """

    def __init__(self, s3, name, job_id, since, read=read_parquet):
        self.s3, self.name, self.job_id, self.since = s3, name, job_id, since
        self.read = read
        self._rows = {}  # key -> rows of that file

    def rows(self):
        checkpoint(self.job_id)
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=BUCKET, Prefix=f"{self.name}/"):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if ("/part-" not in key or key in self._rows
                        or obj["LastModified"].timestamp() < self.since):
                    continue
                body = self.s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                dt = key.split("/")[1].removeprefix("dt=")  # partition column
                self._rows[key] = [dict(row, dt=dt) for row in self.read(body)]
        return [row for rows in self._rows.values() for row in rows]


def wait_for(what, check, timeout=OUTPUT_TIMEOUT, interval=2):
    """Call check() until it returns something truthy; fail after timeout."""
    log.info("waiting up to %ss for %s", timeout, what)
    deadline = time.time() + timeout
    while True:
        result = check()
        if result:
            return result
        if time.time() > deadline:
            pytest.fail(f"timed out after {timeout}s waiting for {what}", pytrace=False)
        time.sleep(interval)


def epoch(ts):
    """Epoch seconds of a timestamp read from Parquet (naive values are UTC)."""
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.timestamp()


def utc(seconds):
    """Naive UTC datetime, as TIMESTAMP columns are read back from Parquet."""
    return datetime.fromtimestamp(seconds, timezone.utc).replace(tzinfo=None)


# --- Fixtures ----------------------------------------------------------------

@pytest.fixture(scope="session")
def kinesis():
    return boto3.client("kinesis", region_name=REGION)


@pytest.fixture(scope="session")
def s3():
    return boto3.client("s3", region_name=REGION)


@pytest.fixture(scope="session")
def jobs():
    """Job id per job ("raw"/"agg"); fails early if they aren't both running once."""
    try:
        running = running_jobs()
    except OSError as e:
        running, error = None, e
    if running is None:
        pytest.fail(f"Flink isn't reachable at {FLINK_REST} ({error}): run make flink-start",
                    pytrace=False)
    found = {}
    for job, name in JOB_NAMES.items():
        ids = running.get(name, [])
        if len(ids) != 1:
            pytest.fail(f"expected 1 running {name} job, found {len(ids)}: "
                        "run make flink-run (and cancel any duplicates)", pytrace=False)
        found[job] = ids[0]
    return found


@pytest.fixture(scope="session")
def restarts_at_start(jobs):
    return {job: num_restarts(jid) for job, jid in jobs.items()}
