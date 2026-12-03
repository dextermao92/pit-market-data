"""Whole-market 1-minute bars with extended hours (Stage 2 P2): acquire, by month and vendor symbol.

What is fetched: every security P1's universe ever marks eligible (`pit.query.get_fetch_list`), over its whole
served life, not only its eligible span (measured 2026-12-02: the eligible span holds ~92% of the bars, so the
rest costs little and keeps pre-listing and post-exclusion behaviour for research). The work unit is
(vendor symbol, calendar month) for months with at least one traded daily bar; the vendor serves a renamed
security's whole history under its current symbol, and a reused ticker's holders come back together (curation
splits them by date with identity's security_symbols).

Bars are as served (SIP, raw prices, 04:00-20:00 ET), one gzipped raw file per batch (a month, up to
`bars_per_batch` estimated bars and `max_symbols` symbols), staged 1:1 with the error rules only (the warn
rules assume one session per file). Acquire only: no identity, adjustment or calendar checks here.

Size (2026-12-02): ~3.0 billion bars, ~300k requests of 10,000 bars. Paced to `requests_per_minute` across
`workers` threads; at 180/min that is ~28 hours, run over US nights. Newest month first, so recent years are
usable first. Resumable: each finished batch leaves a marker in cache/minute_bars/done/; a rerun skips them. Stays
out of the collection window like the daily backfill: no batch starts within STOP_MARGIN of it.

  python -m pit.minute_bars plan config/alpaca_bars.toml                 # sizing only
  python -m pit.minute_bars backfill config/alpaca_bars.toml [YYYY-MM]   # through that month (default: last full)
"""

import hashlib
import json
import os
import random
import sys
import threading
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import polars as pl

from pit import query
from pit.alpaca_bars import SCHEMA, client
from pit.market_hours import collection_window
from pit.rules import check_bars
from pit.storage import read_raw, write_raw_gz, write_staged

DATASET = "minute_bars"
DONE = Path("cache") / "minute_bars" / "done"
NY = ZoneInfo("America/New_York")
STOP_MARGIN = timedelta(minutes=5)
MAX_BARS_PER_DAY = 960  # 04:00-20:00 ET
BAR_FIELDS = {"t": pl.String, "o": pl.Float64, "h": pl.Float64, "l": pl.Float64, "c": pl.Float64,
              "v": pl.Int64, "n": pl.Int64, "vw": pl.Float64}


def _data_dir() -> Path:
    return Path(os.environ.get("DATA_DIR", "data"))


def _config(config_path: str) -> dict:
    return tomllib.loads(Path(config_path).read_text(encoding="utf-8"))["minute_bars"]


def day_estimate(trade_count: pl.Expr) -> pl.Expr:
    """1-minute bars in a day from its daily trade count. Fitted 2026-12-02 on 300 security-months (2017, 2020,
    2024): the total within 1%, a symbol's month within 0.6-1.5x for 80% of them."""
    return pl.min_horizontal(1.4 * trade_count.cast(pl.Float64).pow(0.6), MAX_BARS_PER_DAY)


def estimate(data_dir: Path | None = None) -> pl.DataFrame:
    """(fetch_symbol, month, days, est_bars, eligible_days): traded months of every ever-eligible security, under
    the symbol that serves them."""
    data_dir = data_dir or _data_dir()
    ranges = query.get_fetch_list(data_dir=data_dir).select(
        "security_id", "fetch_symbol", "first_session", "last_session", "first_eligible", "last_eligible")
    def part(f: Path) -> pl.DataFrame:  # one file at a time: the whole join peaks at ~4 GB
        return (pl.scan_parquet(f).filter(pl.col("volume") > 0)
                .select("security_id", "fetch_symbol", "session", "trade_count")
                .join(ranges.lazy(), on=["security_id", "fetch_symbol"])
                .filter(pl.col("session").is_between("first_session", "last_session"))
                .group_by("fetch_symbol", month=pl.col("session").dt.truncate("1mo"))
                .agg(days=pl.len(), est_bars=day_estimate(pl.col("trade_count")).sum(),
                     eligible_days=pl.col("session").is_between("first_eligible", "last_eligible").sum())
                .collect())
    parts = [part(f) for f in sorted((data_dir / "curated" / "identity" / "security_days").glob("*.parquet"))]
    return (pl.concat(parts).group_by("fetch_symbol", "month")   # a reused symbol's holders may sit in two files
            .agg(pl.col("days").sum(), pl.col("est_bars").sum().round().cast(pl.Int64), pl.col("eligible_days").sum())
            .sort("month", "fetch_symbol", descending=[True, False]))


def plan_batches(est: pl.DataFrame, max_bars: int, max_symbols: int,
                 seed: int | None = None) -> list[tuple[date, list[str]]]:
    """(month, symbols) batches: newest month first, symbols in order (or shuffled with `seed`, for rechecks),
    each batch up to max_bars estimated bars and max_symbols symbols."""
    out = []
    for (month,), group in est.sort("month", descending=True).group_by("month", maintain_order=True):
        rows = group.sort("fetch_symbol").select("fetch_symbol", "est_bars").rows()
        if seed is not None:
            random.Random(seed).shuffle(rows)
        batch, total = [], 0
        for sym, bars in rows:
            if batch and (total + bars > max_bars or len(batch) >= max_symbols):
                out.append((month, batch))
                batch, total = [], 0
            batch.append(sym)
            total += bars
        if batch:
            out.append((month, batch))
    return out


def month_range(month: date) -> tuple[datetime, datetime]:
    """[first, last] minute of a calendar month in New York time, as UTC (the vendor's end is inclusive)."""
    nxt = date(month.year + month.month // 12, month.month % 12 + 1, 1)
    start = datetime(month.year, month.month, 1, tzinfo=NY)
    return start.astimezone(timezone.utc), (datetime(nxt.year, nxt.month, 1, tzinfo=NY)
                                            - timedelta(minutes=1)).astimezone(timezone.utc)


class Pacer:
    """At most `per_minute` requests across threads: each caller waits for its slot."""

    def __init__(self, per_minute: float):
        self.interval, self.next, self.lock = 60 / per_minute, 0.0, threading.Lock()

    def wait(self) -> None:
        with self.lock:
            now = time.monotonic()
            slot = max(now, self.next)
            self.next = slot + self.interval
        if slot > now:
            time.sleep(slot - now)


def fetch_month(c: httpx.Client, pacer: Pacer, symbols: list[str], month: date, feed: str,
                retries: int = 5) -> tuple[dict, list[bytes]]:
    """Every page for `symbols` over `month`: (request params, raw page bodies). A 429 waits for the reset;
    a network error or 5xx is retried with backoff, up to `retries` times per page."""
    start, end = month_range(month)
    params = {"symbols": ",".join(symbols), "timeframe": "1Min", "start": start.isoformat(),
              "end": end.isoformat(), "feed": feed, "adjustment": "raw", "limit": 10000}
    bodies, token, tries = [], None, 0
    while True:
        pacer.wait()
        try:
            r = c.get("/v2/stocks/bars", params=params | ({"page_token": token} if token else {}))
            if r.status_code == 429 or r.status_code >= 500:
                raise httpx.HTTPStatusError(str(r.status_code), request=r.request, response=r)
            r.raise_for_status()
        except (httpx.TransportError, httpx.HTTPStatusError) as e:
            status = e.response.status_code if isinstance(e, httpx.HTTPStatusError) else None
            if (status is not None and status != 429 and status < 500) or tries >= retries:
                raise
            tries += 1
            reset = e.response.headers.get("x-ratelimit-reset") if status == 429 else None
            time.sleep(min(60.0, max(1.0, float(reset) - time.time())) if reset else min(60.0, 2.0 ** tries))
            continue
        bodies.append(r.content)
        token = r.json().get("next_page_token")
        if not token:
            return params, bodies


def to_frame(payload: dict) -> pl.DataFrame:
    """Staged columns (alpaca_bars.SCHEMA) from a raw payload's pages."""
    frames = [pl.DataFrame(bars, schema=BAR_FIELDS).with_columns(symbol=pl.lit(sym))
              for page in payload.get("pages", []) for sym, bars in (page.get("bars") or {}).items() if bars]
    if not frames:
        return pl.DataFrame(schema=SCHEMA)
    df = pl.concat(frames)
    return df.select(
        ingested_at=pl.lit(datetime.fromisoformat(payload["ingested_at"])).cast(SCHEMA["ingested_at"]),
        symbol="symbol", bar_start=pl.col("t").str.to_datetime("%Y-%m-%dT%H:%M:%SZ", time_unit="us", time_zone="UTC"),
        open="o", high="h", low="l", close="c", volume="v", trade_count="n", vwap="vw")


def _stage(raw_path: Path, payload: dict) -> tuple[Path, pl.DataFrame, pl.DataFrame]:
    no_prev = pl.DataFrame(schema={"symbol": pl.String, "prev_close": pl.Float64})
    staged, quarantined = check_bars(to_frame(payload), no_prev, intraday=False)
    return write_staged(raw_path, staged, quarantined), staged, quarantined


def stage_file(raw_path: Path) -> tuple[Path, pl.DataFrame, pl.DataFrame]:
    return _stage(raw_path, read_raw(raw_path))


def _marker(done: Path, month: date, symbols: list[str]) -> Path:
    return done / f"{month:%Y-%m}" / hashlib.sha1(",".join(symbols).encode()).hexdigest()[:16]


def done_pairs(data_dir: Path | None = None) -> pl.DataFrame:
    """(fetch_symbol, month, returned) for every finished batch: what an earlier run already holds."""
    rows = []
    for f in (data_dir or _data_dir()).joinpath(DONE).glob("*/*"):
        m = json.loads(f.read_text(encoding="utf-8"))
        returned = set(m["returned"])
        rows += [(s, date.fromisoformat(m["month"]), s in returned) for s in m["symbols"]]
    return pl.DataFrame(rows, schema={"fetch_symbol": pl.String, "month": pl.Date, "returned": pl.Boolean},
                        orient="row")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def backfill(config_path: str, through: date | None = None, stop_by: datetime | None = None,
             max_batches: int | None = None, recheck: bool = True) -> dict:
    """Fetch every planned (symbol, month) through `through`'s month (default: the last full month) that no
    earlier batch holds, whatever batch it was in (so batch sizes can change between runs). A failed batch is
    reported and left for the next run. A symbol-month that came back empty while the daily bars say it traded
    is fetched once more in shuffled batches (as in pit.universe), after every main batch is in."""
    cfg = _config(config_path)
    feed = tomllib.loads(Path(config_path).read_text(encoding="utf-8"))["alpaca"]["feed"]
    data_dir = _data_dir()
    done = data_dir / DONE
    stop_by = stop_by or collection_window(_now())[0]
    today = _now().astimezone(NY).date()
    through = through or (date(today.year, today.month, 1) - timedelta(days=1))
    est = estimate(data_dir).filter(pl.col("month") <= through)
    size = {(s, m): n for s, m, n in est.select("fetch_symbol", "month", "est_bars").iter_rows()}
    pacer = Pacer(cfg["requests_per_minute"])
    stats = {"batches": 0, "skipped": 0, "failed": 0, "rows": 0, "pages": 0, "stopped": False}
    lock = threading.Lock()
    t0 = time.monotonic()

    seen = done_pairs(data_dir).group_by("fetch_symbol", "month").agg(pl.col("returned").any(), tries=pl.len())
    stats["skipped"] = est.join(seen, on=["fetch_symbol", "month"], how="semi").height

    def run(batches: list[tuple[date, list[str]]], name: str) -> None:
        todo = [(m, s) for m, s in batches if not _marker(done, m, s).exists()]
        if max_batches is not None:
            todo = todo[:max_batches]
        total = sum(size.get((s, m), 0) for m, syms in todo for s in syms)
        print(f"{name}: {len(todo)} batches to fetch ({stats['skipped']:,} symbol-months done before), "
              f"~{total / 1e6:,.0f}M bars, stop by {stop_by.astimezone(NY):%Y-%m-%d %H:%M} ET", flush=True)

        finished = [0]

        def one(item: tuple[int, tuple[date, list[str]]]) -> None:
            i, (month, symbols) = item
            if stats["stopped"] or _now() >= stop_by - STOP_MARGIN:
                stats["stopped"] = True
                return
            started = time.monotonic()
            try:
                with client() as c:
                    params, bodies = fetch_month(c, pacer, symbols, month, feed)
                at = _now()
                meta = {"ingested_at": at.isoformat(), "duration_s": round(time.monotonic() - started, 1),
                        "month": str(month), "request": params}
                body = json.dumps(meta)[:-1].encode() + b', "pages": [' + b",".join(bodies) + b"]}"
                raw = write_raw_gz(data_dir, "alpaca", DATASET, body, at)
                payload = meta | {"pages": [json.loads(b) for b in bodies]}
                del body, bodies
                _, staged, quarantined = _stage(raw, payload)
            except Exception as e:  # the next run retries it
                with lock:
                    stats["failed"] += 1
                print(f"  {month:%Y-%m} {symbols[0]}..{symbols[-1]} failed: {e!r}"[:300], flush=True)
                return
            returned = sorted(set(staged["symbol"]) | set(quarantined["symbol"]))
            m = _marker(done, month, symbols)
            m.parent.mkdir(parents=True, exist_ok=True)
            m.write_text(json.dumps({"month": str(month), "symbols": symbols, "returned": returned,
                                     "rows": staged.height, "quarantined": quarantined.height,
                                     "pages": len(payload["pages"]), "raw_path": str(raw),
                                     "seconds": round(time.monotonic() - started, 1)}))
            with lock:
                stats["batches"] += 1
                finished[0] += 1
                stats["rows"] += staged.height
                stats["pages"] += len(payload["pages"])
                n, rows, mins = finished[0], stats["rows"], (time.monotonic() - t0) / 60
            print(f"  [{n}/{len(todo)}] {month:%Y-%m} {symbols[0]}..{symbols[-1]} ({len(symbols)}): "
                  f"{staged.height:,} bars, {len(payload['pages'])} pages, {quarantined.height} quarantined, "
                  f"{time.monotonic() - started:.0f} s | {rows / 1e6:,.1f}M bars in {mins:.0f} min", flush=True)

        with ThreadPoolExecutor(cfg["workers"]) as pool:
            list(pool.map(one, enumerate(todo)))

    run(plan_batches(est.join(seen, on=["fetch_symbol", "month"], how="anti"), cfg["bars_per_batch"],
                     cfg["max_symbols"]), "minute_bars")
    if recheck and not (stats["failed"] or stats["stopped"] or max_batches is not None):
        seen = done_pairs(data_dir).group_by("fetch_symbol", "month").agg(pl.col("returned").any(), tries=pl.len())
        empty = seen.filter(~pl.col("returned") & (pl.col("tries") == 1))   # one recheck, not one per run
        missing = est.join(empty, on=["fetch_symbol", "month"], how="semi")
        if missing.height:
            run(plan_batches(missing, cfg["bars_per_batch"], cfg["max_symbols"], seed=1), "recheck")
    held = done_pairs(data_dir).select("fetch_symbol", "month").unique()
    left = est.join(held, on=["fetch_symbol", "month"], how="anti")
    stats |= {"minutes": round((time.monotonic() - t0) / 60, 1), "symbol_months": est.height,
              "symbol_months_left": left.height, "est_bars_left": int(left["est_bars"].sum())}
    print(f"minute_bars: {'stopped' if stats['stopped'] else 'done'} {stats}", flush=True)
    return stats


def report(config_path: str) -> dict:
    cfg = _config(config_path)
    est = estimate()
    batches = plan_batches(est, cfg["bars_per_batch"], cfg["max_symbols"])
    pages = est["est_bars"].sum() / 10000
    return {"symbol_months": est.height, "symbols": est["fetch_symbol"].n_unique(),
            "traded_days": int(est["days"].sum()), "est_bars": int(est["est_bars"].sum()),
            "batches": len(batches), "est_requests": round(pages + len(batches) / 2),
            "est_hours": round(pages / cfg["requests_per_minute"] / 60, 1)}


if __name__ == "__main__":
    if sys.argv[1] == "plan":
        print(report(sys.argv[2]))
    elif sys.argv[1] == "backfill":
        upto = date.fromisoformat(sys.argv[3] + "-01") if len(sys.argv) > 3 else None
        if upto:
            upto = date(upto.year + upto.month // 12, upto.month % 12 + 1, 1) - timedelta(days=1)
        backfill(sys.argv[2], upto)
