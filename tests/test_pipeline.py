"""Integration tests for the raw and aggregation Flink jobs.

The test input goes on the stream up front (the `sent` fixture) and the tests
check what each job made of it:

  raw   5 records                       -> page_views: every record, byte for byte
  agg   3 + 5 records for 2 postcodes,
        all in one 1-minute window      -> page_views_agg: one row per postcode
                                           with its count
  late  1 record 10 minutes old         -> kept by the raw job, counted by agg in
                                           its own window
  future 1 record an hour ahead         -> kept by the raw job, skipped by agg
  bad   2 malformed records             -> kept as-is by the raw job, skipped by
                                           agg; neither job restarts

Output is committed by checkpoints, which the tests trigger rather than wait
for. The agg job has no watermark: it writes a count of 1 per event, and the
table's aggregation merge engine adds them up per postcode and window, so a
window's count is complete once all its events are committed.

Assumes one shard (the default), so the jobs read records in the order sent.
"""
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pytest

from conftest import (JOB_NAMES, PaimonTable, epoch, log, num_restarts, payload,
                      put_records, running_jobs, wait_for)


@dataclass
class Sent:
    run: str                 # unique per test run, part of every test postcode
    t0: int                  # when the input was put (epoch seconds)
    window: int              # start of the 1-minute window the agg records fall in
    raw: list = field(default_factory=list)
    agg_counts: dict = field(default_factory=dict)  # postcode -> records sent
    bad: list = field(default_factory=list)         # malformed payloads (bytes)
    future: dict = None      # an hour ahead
    late: dict = None        # 10 minutes old

    def postcode(self, tag):
        return f"IT-{self.run}-{tag}"


@pytest.fixture(scope="module")
def sent(kinesis, jobs, restarts_at_start):
    t0 = int(time.time())
    window = t0 // 60 * 60 - 60  # the last full minute, so every event is in the past
    s = Sent(run=uuid.uuid4().hex[:6].upper(), t0=t0, window=window)

    s.raw = [{"user_id": 100 + i, "postcode": s.postcode("RAW"),
              "webpage": f"www.website.com/it-{i}.html", "timestamp": t0 - i}
             for i in range(5)]

    # Spread over the window
    s.agg_counts = {s.postcode("A"): 3, s.postcode("B"): 5}
    agg = [{"user_id": 200 + i, "postcode": pc, "webpage": "www.website.com/index.html",
            "timestamp": window + i * 7}
           for pc, n in s.agg_counts.items() for i in range(n)]

    s.late = {"user_id": 300, "postcode": s.postcode("LATE"),
              "webpage": "www.website.com/late.html", "timestamp": t0 - 600}
    s.future = {"user_id": 400, "postcode": s.postcode("FUTURE"),
                "webpage": "www.website.com/future.html", "timestamp": t0 + 3600}

    # Tagged with the run, so they can be found in the raw output
    s.bad = [f"this is not json {s.postcode('BAD')}".encode(),
             f'{{"user_id": 1, "postcode": "{s.postcode("BAD")}'.encode()]

    log.info("run %s: putting %d raw, %d agg, 1 late, 1 future and %d malformed records",
             s.run, len(s.raw), len(agg), len(s.bad))
    put_records(kinesis, s.bad + s.raw + agg + [s.late, s.future])
    return s


@pytest.fixture(scope="module")
def raw_table(paimon, jobs):
    return PaimonTable(paimon, "page_views", jobs["raw"])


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
def agg_rows(paimon, jobs, sent):
    """The agg job's rows for this run's postcodes, once every count is there."""
    table = PaimonTable(paimon, "page_views_agg", jobs["agg"])
    want = dict(sent.agg_counts, **{sent.postcode("LATE"): 1})
    ours = set(want) | {sent.postcode("FUTURE")}

    def check():
        got = {r["postcode"]: r["pageviews"] for r in table.rows() if r["postcode"] in want}
        return all(got.get(pc, 0) >= n for pc, n in want.items())

    wait_for("this run's counts in page_views_agg", check)
    # Once more, so a count that went too far (or a future row) is committed too
    return [r for r in table.rows() if r["postcode"] in ours]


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

    # dt is the (UTC) date the window starts
    for r in agg_rows:
        assert r["dt"] == r["window_start"].date().isoformat(), r


def test_agg_counts_late_records(sent, agg_rows):
    # There's no watermark to drop it: it counts in the window it belongs to
    window = sent.late["timestamp"] // 60 * 60
    late = [(epoch(r["window_start"]), epoch(r["window_end"]), r["pageviews"])
            for r in agg_rows if r["postcode"] == sent.postcode("LATE")]
    assert late == [(window, window + 60, 1)]


def test_agg_skips_future_records(sent, agg_rows):
    future = [r for r in agg_rows if r["postcode"] == sent.postcode("FUTURE")]
    assert future == [], "an event from the future was aggregated"


def test_raw_keeps_late_records(sent, raw_table):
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
