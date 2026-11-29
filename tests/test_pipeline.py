"""Integration tests for the raw and aggregation Flink jobs.

All test input goes on the stream once, up front (the `sent` fixture), and the
tests check what each job made of it:

  raw   5 records                       -> page_views: every record, unchanged
  agg   3 + 5 records for 2 postcodes,
        all in the current minute       -> page_views_agg: one row per postcode
  late  1 record 10 minutes old         -> kept by the raw job, dropped by agg
  bad   2 malformed records             -> skipped; neither job restarts

The aggregation checks take up to ~3 minutes: a 1-minute window is only written
once an event 1 minute past its end arrives (the job's watermark delay), so the
test waits for the clock to get there and then puts such an event.

Assumes one shard (the default), so the jobs read records in the order sent.
"""
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pytest

from conftest import (CONSUMERS, JOB_NAMES, STREAM, S3Table, epoch, log, num_restarts,
                      put_records, running_jobs, wait_for)

# Late records are older than this (the agg job's watermark delay)
WATERMARK_DELAY = 60


@dataclass
class Sent:
    run: str                 # unique per test run, part of every test postcode
    t0: int                  # when the input was put (epoch seconds)
    window: int              # start of the 1-minute window the agg records fall in
    raw: list = field(default_factory=list)
    agg_counts: dict = field(default_factory=dict)  # postcode -> records sent
    late: dict = None

    def postcode(self, tag):
        return f"IT-{self.run}-{tag}"

    @property
    def since(self):
        """Output files of this run are written after this (epoch seconds)."""
        return self.t0 - 5


@pytest.fixture(scope="module")
def sent(kinesis, jobs, restarts_at_start):
    t0 = int(time.time())
    s = Sent(run=uuid.uuid4().hex[:6].upper(), t0=t0, window=t0 - t0 % 60)

    s.raw = [{"user_id": 100 + i, "postcode": s.postcode("RAW"),
              "webpage": f"www.website.com/it-{i}.html", "timestamp": t0 - i}
             for i in range(5)]

    # Timestamps between the window start and now, so all in the same window
    s.agg_counts = {s.postcode("A"): 3, s.postcode("B"): 5}
    agg = [{"user_id": 200 + i, "postcode": pc, "webpage": "www.website.com/index.html",
            "timestamp": s.window + i % (t0 - s.window + 1)}
           for pc, n in s.agg_counts.items() for i in range(n)]

    s.late = {"user_id": 300, "postcode": s.postcode("LATE"),
              "webpage": "www.website.com/late.html", "timestamp": t0 - 600}

    bad = [b"this is not json", b'{"user_id": 1, "postcode": ']

    log.info("run %s: putting %d raw, %d agg and 2 malformed records",
             s.run, len(s.raw), len(agg))
    put_records(kinesis, bad + s.raw + agg)
    # Put the late record once the jobs' watermark has moved past the records
    # above (watermarks are emitted periodically), so it really is late
    time.sleep(5)
    put_records(kinesis, [s.late])
    return s


@pytest.fixture(scope="module")
def raw_rows(s3, sent):
    """The raw job's rows for this run's raw and late records."""
    table = S3Table(s3, "page_views", sent.since)
    wanted = {sent.postcode("RAW"), sent.postcode("LATE")}
    expected = len(sent.raw) + 1

    def check():
        rows = [r for r in table.rows() if r["postcode"] in wanted]
        return rows if len(rows) >= expected else None

    return wait_for(f"{expected} rows in page_views", check)


@pytest.fixture(scope="module")
def agg_rows(kinesis, s3, sent):
    """The agg job's rows for this run's postcodes, once their window has closed."""
    # The window closes when the watermark (newest event - delay) passes its end
    close_at = sent.window + 60 + WATERMARK_DELAY + 1
    log.info("window %s closes on an event at or after %s: waiting until then",
             _hms(sent.window), _hms(close_at))
    time.sleep(max(0, close_at - time.time()))
    put_records(kinesis, [{"user_id": 0, "postcode": sent.postcode("WATERMARK"),
                           "webpage": "www.website.com/index.html",
                           "timestamp": int(time.time())}])

    table = S3Table(s3, "page_views_agg", sent.since)
    wanted = set(sent.agg_counts) | {sent.postcode("LATE")}

    def check():
        rows = [r for r in table.rows() if r["postcode"] in wanted]
        return rows if set(sent.agg_counts) <= {r["postcode"] for r in rows} else None

    return wait_for("both postcodes' rows in page_views_agg", check)


def _hms(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%H:%M:%S UTC")


# --- Setup -------------------------------------------------------------------

def test_each_job_has_its_own_active_efo_consumer(kinesis):
    arn = kinesis.describe_stream_summary(StreamName=STREAM)["StreamDescriptionSummary"]["StreamARN"]
    status = {c["ConsumerName"]: c["ConsumerStatus"]
              for c in kinesis.list_stream_consumers(StreamARN=arn)["Consumers"]}
    assert CONSUMERS["raw"] != CONSUMERS["agg"]
    for job, name in CONSUMERS.items():
        assert status.get(name) == "ACTIVE", \
            f"{job} job's consumer {name} is {status.get(name)} (run make tf-apply)"


def test_both_jobs_running(jobs):
    assert jobs["raw"] != jobs["agg"]


# --- Raw job -----------------------------------------------------------------

def test_raw_writes_every_record_unchanged(sent, raw_rows):
    rows = [r for r in raw_rows if r["postcode"] == sent.postcode("RAW")]
    fields = ("user_id", "postcode", "webpage", "timestamp")
    # Compared as sorted lists, so a duplicated record fails too
    assert sorted(tuple(r[f] for f in fields) for r in rows) == \
        sorted(tuple(rec[f] for f in fields) for rec in sent.raw)

    # dt is the (UTC) date the record was processed
    dates = {datetime.fromtimestamp(t, timezone.utc).date().isoformat()
             for t in (sent.t0, time.time())}
    for r in rows:
        assert epoch(r["event_time"]) == r["timestamp"], r
        assert r["dt"] in dates, r


def test_raw_keeps_late_records(sent, raw_rows):
    late = [r for r in raw_rows if r["postcode"] == sent.postcode("LATE")]
    assert [r["timestamp"] for r in late] == [sent.late["timestamp"]]


# --- Aggregation job ---------------------------------------------------------

def test_agg_counts_page_views_per_postcode_per_minute(sent, agg_rows):
    got = [(r["postcode"], epoch(r["window_start"]), epoch(r["window_end"]), r["pageviews"])
           for r in agg_rows if r["postcode"] in sent.agg_counts]
    want = [(pc, sent.window, sent.window + 60, n) for pc, n in sent.agg_counts.items()]
    assert sorted(got) == sorted(want)


def test_agg_drops_late_records(sent, agg_rows):
    late = [r for r in agg_rows if r["postcode"] == sent.postcode("LATE")]
    assert late == [], "a record older than the watermark was aggregated"


# --- Both --------------------------------------------------------------------

def test_jobs_kept_running_without_restarts(jobs, restarts_at_start, raw_rows, agg_rows):
    # Uses raw_rows/agg_rows so it runs after all input (incl. malformed) is processed
    running = running_jobs()
    for job, job_id in jobs.items():
        assert job_id in running.get(JOB_NAMES[job], []), f"{job} job is no longer running"
        assert num_restarts(job_id) == restarts_at_start[job], f"{job} job restarted"
