"""pit.minute_bars: sizing from identity, month batches, paging with retries, gzipped raw staged 1:1, resumable
markers, the stop before the collection window, and the recheck of symbols that came back empty."""

import json
from datetime import UTC, date, datetime, timedelta

import httpx
import polars as pl
import pytest

from pit import minute_bars, pipeline
from pit.storage import read_raw


def bar(t: str, c: float = 10.0) -> dict:
    return {"t": t, "o": c, "h": c, "l": c, "c": c, "v": 100, "n": 3, "vw": c}


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("APCA_API_KEY_ID", "k")
    monkeypatch.setenv("APCA_API_SECRET_KEY", "s")
    cfg = tmp_path / "bars.toml"
    cfg.write_text('[alpaca]\nfeed = "sip"\n[minute_bars]\nrequests_per_minute = 60000\nworkers = 1\n'
                   'bars_per_batch = 100\nmax_symbols = 2\n')
    ident = tmp_path / "curated" / "identity"
    (ident / "security_days").mkdir(parents=True)
    rows = [("meta", "FB", "META", date(2021, 3, 1), 10_000), ("meta", "META", "META", date(2021, 4, 1), 10_000),
            ("aa", "AA", "AA", date(2021, 4, 1), 1), ("bb", "BB", "BB", date(2021, 4, 2), 1),
            ("old", "OLD", "OLD", date(2016, 1, 4), 1)]   # never eligible: not fetched
    pl.DataFrame([{"security_id": s, "symbol": y, "fetch_symbol": f, "session": d, "trade_count": n,
                   "volume": 1000} for s, y, f, d, n in rows]).write_parquet(ident / "security_days" / "part-0.parquet")
    pl.DataFrame({"security_id": ["meta", "meta", "aa", "bb", "old"], "symbol": ["FB", "META", "AA", "BB", "OLD"],
                  "fetch_symbol": ["META", "META", "AA", "BB", "OLD"],
                  "valid_from": [date(2021, 3, 1), date(2021, 4, 1), date(2021, 4, 1), date(2021, 4, 2), date(2016, 1, 4)],
                  "valid_to": [date(2021, 3, 31), date(2021, 4, 30), date(2021, 4, 1), date(2021, 4, 2), date(2016, 1, 4)],
                  }).write_parquet(ident / "security_symbols.parquet")
    pl.DataFrame({"session": [date(2021, 4, 1), date(2021, 4, 2), date(2021, 4, 5)], "security_id": ["meta", "aa", "bb"],
                  "eligible": [True] * 3}).write_parquet(tmp_path / "curated" / "universe_daily.parquet")
    return cfg


def test_estimate_and_batches(root, tmp_path):
    est = minute_bars.estimate(tmp_path)
    assert est.select("fetch_symbol", "month", "days").rows() == [
        ("AA", date(2021, 4, 1), 1), ("BB", date(2021, 4, 1), 1), ("META", date(2021, 4, 1), 1),
        ("META", date(2021, 3, 1), 1)]   # FB's month comes under META; OLD was never eligible
    assert est.filter(pl.col("fetch_symbol") == "META")["est_bars"].to_list() == [352, 352]   # 1.4 * 10000^0.6
    batches = minute_bars.plan_batches(est, max_bars=100, max_symbols=2)
    assert batches == [(date(2021, 4, 1), ["AA", "BB"]), (date(2021, 4, 1), ["META"]), (date(2021, 3, 1), ["META"])]


def test_month_range_is_new_york_month():
    start, end = minute_bars.month_range(date(2021, 3, 1))
    assert start == datetime(2021, 3, 1, 5, tzinfo=UTC)       # EST
    assert end == datetime(2021, 4, 1, 3, 59, tzinfo=UTC)     # EDT, the last minute of March
    assert minute_bars.month_range(date(2021, 12, 1))[1] == datetime(2022, 1, 1, 4, 59, tzinfo=UTC)


def serve(monkeypatch, handler):
    calls = []

    def wrapped(request):
        calls.append(dict(request.url.params))
        return handler(request, len(calls))
    monkeypatch.setattr(minute_bars, "client", lambda: httpx.Client(
        base_url="https://data.alpaca.markets", transport=httpx.MockTransport(wrapped)))
    monkeypatch.setattr(minute_bars.time, "sleep", lambda s: None)
    return calls


def market(request, n):
    syms = request.url.params["symbols"].split(",")
    if request.url.params.get("page_token") is None and syms == ["AA", "BB"]:
        return httpx.Response(200, json={"bars": {"AA": [bar("2021-04-01T13:30:00Z")]}, "next_page_token": "p2"})
    return httpx.Response(200, json={"bars": {s: [bar("2021-04-01T13:31:00Z", 11.0)] for s in syms if s != "BB"},
                                      "next_page_token": None})


def test_backfill_writes_gz_raw_staged_and_markers_then_resumes(root, tmp_path, monkeypatch):
    calls = serve(monkeypatch, market)
    far = datetime.now(UTC) + timedelta(days=2)
    stats = minute_bars.backfill(str(root), date(2021, 4, 30), stop_by=far, recheck=False)
    assert stats["batches"] == 3 and stats["failed"] == 0 and stats["rows"] == 4
    assert [c["symbols"] for c in calls] == ["AA,BB", "AA,BB", "META", "META"]
    assert calls[0]["start"] == "2021-04-01T04:00:00+00:00" and calls[0]["timeframe"] == "1Min"
    raws = sorted(tmp_path.glob("raw/source=alpaca/ingest_date=*/minute_bars/*.json.gz"))
    assert len(raws) == 3
    first = read_raw(raws[0])
    assert first["month"] == "2021-04-01" and len(first["pages"]) == 2
    staged = pl.read_parquet(tmp_path / "staged" / "minute_bars" / "*" / "*.parquet")
    assert staged.height == 4 and staged.schema["bar_start"] == pl.Datetime("us", "UTC")
    # restage through the pipeline's stager gives the same rows
    assert pipeline.STAGERS["minute_bars"](raws[0])[1].height == 2
    assert minute_bars.done_pairs(tmp_path).filter(~pl.col("returned"))["fetch_symbol"].to_list() == ["BB"]
    again = minute_bars.backfill(str(root), date(2021, 4, 30), stop_by=far, recheck=False)
    assert again["batches"] == 0 and again["skipped"] == 4 and len(calls) == 4
    # a smaller batch size plans different batches, but nothing already held is fetched again
    root.write_text(root.read_text().replace("bars_per_batch = 100", "bars_per_batch = 1"))
    assert minute_bars.backfill(str(root), date(2021, 4, 30), stop_by=far, recheck=False)["batches"] == 0


def test_backfill_rechecks_empty_symbols_and_retries_errors(root, tmp_path, monkeypatch):
    def flaky(request, n):
        if n == 1:
            return httpx.Response(503)
        if n == 2:
            return httpx.Response(429, headers={"x-ratelimit-reset": "0"})
        return market(request, n)
    calls = serve(monkeypatch, flaky)
    stats = minute_bars.backfill(str(root), date(2021, 4, 30), stop_by=datetime.now(UTC) + timedelta(days=2))
    assert stats["failed"] == 0
    assert [c["symbols"] for c in calls][-1] == "BB"   # BB traded on 2021-04-02 but came back empty: once more alone


def test_backfill_failed_batch_is_retried_next_run(root, tmp_path, monkeypatch):
    def broken(request, n):
        if request.url.params["symbols"] == "META" and "2021-03" in request.url.params["start"]:
            return httpx.Response(403, json={"message": "forbidden"})
        return market(request, n)
    serve(monkeypatch, broken)
    far = datetime.now(UTC) + timedelta(days=2)
    assert minute_bars.backfill(str(root), date(2021, 4, 30), stop_by=far)["failed"] == 1
    calls = serve(monkeypatch, market)
    assert minute_bars.backfill(str(root), date(2021, 4, 30), stop_by=far)["batches"] == 2
    assert [c["symbols"] for c in calls] == ["META", "BB"]   # the failed batch, then the recheck it was holding up


def test_backfill_stops_before_the_collection_window(root, tmp_path, monkeypatch):
    calls = serve(monkeypatch, market)
    stats = minute_bars.backfill(str(root), date(2021, 4, 30), stop_by=datetime.now(UTC) + timedelta(minutes=4))
    assert stats["stopped"] and stats["batches"] == 0 and calls == []


def test_backfill_through_excludes_later_months(root, tmp_path, monkeypatch):
    calls = serve(monkeypatch, market)
    minute_bars.backfill(str(root), date(2021, 3, 31), stop_by=datetime.now(UTC) + timedelta(days=2))
    assert [c["symbols"] for c in calls] == ["META"] and "2021-03-01" in calls[0]["start"]


def test_marker_records_what_came_back(root, tmp_path, monkeypatch):
    serve(monkeypatch, market)
    minute_bars.backfill(str(root), date(2021, 4, 30), stop_by=datetime.now(UTC) + timedelta(days=2), recheck=False)
    m = json.loads(next((tmp_path / minute_bars.DONE / "2021-04").glob("*")).read_text())
    assert {"month", "symbols", "returned", "rows", "pages", "raw_path"} <= set(m)
