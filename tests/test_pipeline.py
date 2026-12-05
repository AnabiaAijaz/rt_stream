"""Integration tests for the raw and aggregation Flink jobs.

The test input goes on the stream up front (the `sent` fixture) and the tests
check what each job made of it:

  raw   5 records                       -> page_views: every record, byte for byte
  agg   3 + 5 records for 2 postcodes,
        all in one 1-minute window      -> page_views_agg: one row per postcode
  late  1 record 10 minutes old         -> kept by the raw job, dropped by agg
  future 1 record an hour ahead, put
         before the agg records         -> kept by the raw job; agg doesn't let it
                                           move the watermark, or the agg records
                                           after it would be late and dropped
  bad   2 malformed records             -> kept as-is by the raw job, skipped by
                                           agg; neither job restarts

Output is committed by checkpoints, which the tests trigger rather than wait
for. What takes time is the aggregation window: it is only written once an
event 1 minute (the watermark delay) past its end arrives, and the agg job
won't let a future event move the watermark (see `future`), so the test waits
for the clock to get there (10-70 s). The window is the one that started up to 50 s before the run, as
early as it can be while its records stay newer than the watermark.

Assumes one shard (the default), so the jobs read records in the order sent.
"""
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pytest

from conftest import (CONSUMERS, JOB_NAMES, STREAM, S3Table, epoch, log, num_restarts,
                      payload, put_records, read_raw, running_jobs, wait_for)

# The agg job's watermark trails the newest event by this much (seconds)
WATERMARK_DELAY = 60
# Test events are at most this old when put, so they stay on time even if the
# watermark is already as far as it can get (now - WATERMARK_DELAY)
MAX_AGE = 50


@dataclass
class Sent:
    run: str                 # unique per test run, part of every test postcode
    t0: int                  # when the input was put (epoch seconds)
    window: int              # start of the 1-minute window the agg records fall in
    raw: list = field(default_factory=list)
    agg_counts: dict = field(default_factory=dict)  # postcode -> records sent
    bad: list = field(default_factory=list)         # malformed payloads (bytes)
    future: dict = None      # an hour ahead, put before the agg records
    late: dict = None        # put by agg_rows, once the window can close

    def postcode(self, tag):
        return f"IT-{self.run}-{tag}"

    @property
    def since(self):
        """Output files of this run are written after this (epoch seconds)."""
        return self.t0 - 5


@pytest.fixture(scope="module")
def sent(kinesis, jobs, restarts_at_start):
    t0 = int(time.time())
    window = (t0 - MAX_AGE) // 60 * 60
    s = Sent(run=uuid.uuid4().hex[:6].upper(), t0=t0, window=window)

    s.raw = [{"user_id": 100 + i, "postcode": s.postcode("RAW"),
              "webpage": f"www.website.com/it-{i}.html", "timestamp": t0 - i}
             for i in range(5)]

    # Timestamps in the window, and no more than MAX_AGE old
    first, last = max(window, t0 - MAX_AGE), min(window + 59, t0)
    s.agg_counts = {s.postcode("A"): 3, s.postcode("B"): 5}
    agg = [{"user_id": 200 + i, "postcode": pc, "webpage": "www.website.com/index.html",
            "timestamp": first + i % (last - first + 1)}
           for pc, n in s.agg_counts.items() for i in range(n)]

    # If this moved the watermark, every agg record after it would be late
    s.future = {"user_id": 400, "postcode": s.postcode("FUTURE"),
                "webpage": "www.website.com/future.html", "timestamp": t0 + 3600}

    # Tagged with the run, so they can be found in the raw output
    s.bad = [f"this is not json {s.postcode('BAD')}".encode(),
             f'{{"user_id": 1, "postcode": "{s.postcode("BAD")}'.encode()]

    log.info("run %s: putting %d raw, 1 future, %d agg and %d malformed records",
             s.run, len(s.raw), len(agg), len(s.bad))
    put_records(kinesis, s.bad + s.raw + [s.future] + agg)
    return s


@pytest.fixture(scope="module")
def raw_table(s3, jobs, sent):
    return S3Table(s3, "page_views", jobs["raw"], sent.since, read=read_raw)


def tagged(rows, postcode):
    """Raw rows whose payload mentions the (run-unique) postcode."""
    return [r for r in rows if postcode.encode() in r["data"]]


@pytest.fixture(scope="module")
def raw_rows(sent, raw_table):
    """The raw job's rows for this run's raw and malformed records."""
    def check():
        rows = raw_table.rows()
        raw, bad = tagged(rows, sent.postcode("RAW")), tagged(rows, sent.postcode("BAD"))
        return raw + bad if len(raw) >= len(sent.raw) and len(bad) >= len(sent.bad) else None

    return wait_for(f"{len(sent.raw) + len(sent.bad)} records in page_views", check)


@pytest.fixture(scope="module")
def agg_rows(kinesis, s3, jobs, sent):
    """The agg job's rows for this run's postcodes, once their window has closed."""
    # The window closes when the watermark (newest event - delay) passes its end
    close_at = sent.window + 60 + WATERMARK_DELAY + 1
    log.info("window %s closes on an event at or after %s: waiting %ds",
             _hms(sent.window), _hms(close_at), max(0, close_at - time.time()))
    time.sleep(max(0, close_at - time.time()))

    # The late record goes last: by now the watermark is well past its window
    now = int(time.time())
    sent.late = {"user_id": 300, "postcode": sent.postcode("LATE"),
                 "webpage": "www.website.com/late.html", "timestamp": now - 600}
    put_records(kinesis, [{"user_id": 0, "postcode": sent.postcode("WATERMARK"),
                           "webpage": "www.website.com/index.html", "timestamp": now},
                          sent.late])

    table = S3Table(s3, "page_views_agg", jobs["agg"], sent.since)
    wanted = set(sent.agg_counts) | {sent.postcode("LATE")}

    def check():
        rows = [r for r in table.rows() if r["postcode"] in wanted]
        return rows if set(sent.agg_counts) <= {r["postcode"] for r in rows} else None

    wait_for("both postcodes' rows in page_views_agg", check)
    # Once more, so a late row that wrongly made it would be committed too
    return [r for r in table.rows() if r["postcode"] in wanted]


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


# --- Raw job -----------------------------------------------------------------

def test_raw_writes_every_record_unchanged(sent, raw_rows):
    # Exactly the bytes put, malformed ones included. Compared as sorted
    # lists, so a duplicated record fails too.
    assert sorted(r["data"] for r in raw_rows) == \
        sorted(payload(rec) for rec in sent.raw + sent.bad)

    # dt is the (UTC) date Kinesis received the record, sometime between
    # the first put and now
    dates = {datetime.fromtimestamp(t, timezone.utc).date().isoformat()
             for t in (sent.t0, time.time())}
    for r in raw_rows:
        assert r["dt"] in dates, r


# --- Aggregation job ---------------------------------------------------------

def test_agg_counts_page_views_per_postcode_per_minute(sent, agg_rows):
    got = [(r["postcode"], epoch(r["window_start"]), epoch(r["window_end"]), r["pageviews"])
           for r in agg_rows if r["postcode"] in sent.agg_counts]
    want = [(pc, sent.window, sent.window + 60, n) for pc, n in sent.agg_counts.items()]
    assert sorted(got) == sorted(want)


def test_agg_drops_late_records(sent, agg_rows):
    late = [r for r in agg_rows if r["postcode"] == sent.postcode("LATE")]
    assert late == [], "a record older than the watermark was aggregated"


def test_raw_keeps_late_records(sent, raw_table, agg_rows):
    # The late record is put by agg_rows
    def check():
        return tagged(raw_table.rows(), sent.postcode("LATE"))

    late = wait_for("the late record in page_views", check)
    assert [r["data"] for r in late] == [payload(sent.late)]


def test_raw_keeps_future_records(sent, raw_table):
    def check():
        return tagged(raw_table.rows(), sent.postcode("FUTURE"))

    future = wait_for("the future record in page_views", check)
    assert [r["data"] for r in future] == [payload(sent.future)]


# --- Both --------------------------------------------------------------------

def test_jobs_kept_running_without_restarts(jobs, restarts_at_start, raw_rows, agg_rows):
    # Uses raw_rows/agg_rows so it runs after all input (incl. malformed) is processed
    running = running_jobs()
    for job, job_id in jobs.items():
        assert job_id in running.get(JOB_NAMES[job], []), f"{job} job is no longer running"
        assert num_restarts(job_id) == restarts_at_start[job], f"{job} job restarted"
