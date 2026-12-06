"""Shared setup for the integration tests of the Flink jobs.

The tests run against the pipeline as deployed: the Kinesis stream and the
bucket (make tf-apply), and both Flink jobs running on the local cluster (make
flink-run). They put records tagged with postcodes unique to the run and look
for them in the jobs' Paimon tables, so other data on the stream doesn't
disturb them. Settings come from the environment (see tests/Makefile).
"""
import base64
import json
import logging
import os
import time
import urllib.request
from datetime import timezone

import boto3
import pytest
from pypaimon import CatalogFactory

log = logging.getLogger("it")
logging.getLogger("botocore").setLevel(logging.WARNING)  # no "Found credentials..."
logging.getLogger("pypaimon").setLevel(logging.WARNING)  # no "scan plan completed"

STREAM = os.environ["STREAM_NAME"]
BUCKET = os.environ["S3_BUCKET"]
REGION = os.environ["AWS_REGION"]
FLINK_REST = os.environ["FLINK_REST"]
# Basic auth for FLINK_REST (the proxy in front of Flink, local-run/docker-compose.yml)
FLINK_AUTH = "Basic " + base64.b64encode(
    f'{os.environ["FLINK_REST_USER"]}:{os.environ["FLINK_REST_PASSWORD"]}'.encode()).decode()
PAIMON_PREFIX = os.environ["PAIMON_PREFIX"]
PAIMON_DATABASE = os.environ["PAIMON_DATABASE"]
# Set for LocalStack (TARGET=local), unset for AWS
ENDPOINT = os.environ.get("AWS_ENDPOINT_URL")

# pipeline.name of each job (app/sql/*.sql.tmpl)
JOB_NAMES = {"raw": "rt-stream-raw", "agg": "rt-stream-agg"}

# Output is committed to the tables when a checkpoint completes. The tests trigger one before
# each look (see PaimonTable), so it normally shows up within seconds.
OUTPUT_TIMEOUT = 60


# --- Flink -------------------------------------------------------------------

def flink_get(path):
    req = urllib.request.Request(FLINK_REST + path, headers={"Authorization": FLINK_AUTH})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)


def flink_post(path, body=None):
    req = urllib.request.Request(FLINK_REST + path, data=json.dumps(body or {}).encode(),
                                 headers={"Content-Type": "application/json", "Authorization": FLINK_AUTH},
                                 method="POST")
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)


def checkpoint(job_id, timeout=30):
    """Take a checkpoint of the job now and wait for it; the Paimon sinks
    commit what they have written when one completes. Returns whether it did."""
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


# --- Paimon output -----------------------------------------------------------

class PaimonTable:
    """Rows of one of the jobs' Paimon tables, as of its latest snapshot (for
    page_views_agg, merged per key by its aggregation merge engine).

    Each read first checkpoints `job_id`, the job writing the table, so what
    it has processed so far is committed.
    """

    def __init__(self, catalog, name, job_id):
        self.catalog, self.name, self.job_id = catalog, name, job_id

    def rows(self):
        checkpoint(self.job_id)
        table = self.catalog.get_table(f"{PAIMON_DATABASE}.{self.name}")
        read = table.new_read_builder()
        return read.new_read().to_arrow(read.new_scan().plan().splits()).to_pylist()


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
    """Epoch seconds of a timestamp read from a table (naive values are UTC)."""
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.timestamp()


# --- Fixtures ----------------------------------------------------------------

@pytest.fixture(scope="session")
def kinesis():
    return boto3.client("kinesis", region_name=REGION)


@pytest.fixture(scope="session")
def paimon():
    """The jobs' Paimon warehouse. Credentials come from the environment."""
    options = {"warehouse": f"s3://{BUCKET}/{PAIMON_PREFIX}", "s3.region": REGION}
    if ENDPOINT:
        options.update({"s3.endpoint": ENDPOINT, "s3.path.style.access": "true"})
    return CatalogFactory.create(options)


@pytest.fixture(scope="session")
def jobs():
    """Job id per job ("raw"/"agg"); fails early if they aren't both running once."""
    try:
        running = running_jobs()
    except OSError as e:
        pytest.fail(f"Flink isn't reachable at {FLINK_REST} ({e}): run make flink-start",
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
