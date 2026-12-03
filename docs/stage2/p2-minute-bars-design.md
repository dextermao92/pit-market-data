# Stage 2 P2: whole-market 1-minute bars

Status: P2a (acquire) built 2026-12-02; the first backfill started that evening. P2b (curate) is designed after
looking at the data, as in P1.

## Goal

1-minute bars with extended hours for every security P1's universe ever marks eligible, so intraday research on
US small and mid caps has the same survivorship-free base as the daily data: delisted securities included,
renames and reused tickers resolved by P1's identity.

## Decisions

1. **Whole life, not the eligible span.** `get_fetch_list()` gives both. Measured on 2026-12-02 with an estimate
   fitted on daily trade counts: the eligible span holds 9.8 of 10.7 (unscaled) billion estimated bars, ~92%. The
   rest is thin trading before a security first qualifies or after it drops out, which research wants anyway
   (pre-listing behaviour, the run-up to an exclusion). Per the Stage 2 rule (acquire first, curate later), fetch
   it all.
2. **Work unit: (vendor symbol, calendar month)**, only months with at least one traded daily bar under that
   symbol's range (659,393 symbol-months, 8,169 symbols). The vendor serves a renamed security's whole history
   under its current symbol (META returns FB's bars), and a reused ticker's holders come back under one symbol;
   P2b assigns each bar to a security by date with `security_symbols`, as for daily bars.
3. **As served:** SIP feed, raw prices, 04:00–20:00 ET, the vendor's 1-minute bars (OHLC, volume, trade count,
   VWAP). Months run from New York midnight to the last minute of the month.
4. **Newest month first**, so the recent years are usable after the first night.
5. **Raw gzipped** (`raw/source=alpaca/.../minute_bars/<ts>.json.gz`, the page bodies as served), staged 1:1 to
   Parquet with the error rules only (required fields, duplicate bar, OHLC invariant). The intraday warn rules
   assume one session per file and are left to P2b.

## Measured (2026-12-02)

| | |
|---|---|
| Rate limit | Free plan, 200 requests/min (`x-ratelimit-limit`); 10,000 bars a page, ~1 MB of JSON |
| Page latency | 0.65–1.4 s, so one connection does 45–90 requests a minute: 4 threads share a 180/min pacer |
| Bars per security-day | ~210 on average over 300 sampled security-months (2017, 2020, 2024); 1 to 650 |
| Estimate | `min(1.4 * trade_count^0.6, 960)` per traded day: within 1% in total on the sample, 0.6–1.5x per symbol-month for 80%; November 2026 batches came back at ~0.7x |
| Total | ~3.5 billion bars estimated (~2.5 if the November ratio holds), ~250–360k requests, 24–33 hours at 180/min |
| Disk | ~18 bytes a bar gzipped raw plus ~17 staged: ~120 GB in all (915 GB free on E:) |
| Memory | ~2 GB peak (the sizing join, one identity file at a time) plus ~100 MB per batch in flight |

## How it runs

`pit.minute_bars.backfill`: plan from the estimate, skip every symbol-month an earlier batch holds (markers in
`cache/minute_bars/done/<month>/`, so batch sizes can change between runs), fetch batches of up to 450k
estimated bars and 1,000 symbols, write raw, stage, write the marker. A failed batch is reported and retried by
the next run. A symbol-month that came back empty although the daily bars say it traded is fetched once more in
shuffled batches after every main batch is in.

Stays out of the collection window like every heavy job: no batch starts within 5 minutes of 08:00 ET on a
session day. The `minute_bars` DAG runs every evening at 18:30 ET, after `eod`, and fetches until the next
window: about 13 hours on a weeknight, through to Monday on a Friday. It sends a summary (bars, requests,
progress in symbol-months) when it fetched anything. Through the last full month by default: once the history
is in, each month is fetched after it closes.

By hand (outside the collection window):

```bash
python -m pit.minute_bars plan config/alpaca_bars.toml               # sizing
python -m pit.minute_bars backfill config/alpaca_bars.toml [YYYY-MM] # through that month
```

The first run was started by hand on the host on 2026-12-02 at 20:15 ET (log in
`data/cache/minute_bars/`), before the DAG was deployed; the DAG resumes from its markers.

## Next

- **Daily top-up** of the current month (today the newest data is the last full month), for the securities
  eligible now: about 4,000 symbols, ~1.2M bars, ~120 requests a session, in `eod` or this DAG.
- **P2b, after looking at the data:** bars by security (identity), a curated layout by month for fast reads,
  `get_minute_bars(security_ids, start, end, as_of, adjust)` on top of `adjust_daily`'s factors, reconciliation
  with the daily bars (volume and close per session), and coverage per year (symbol-months that returned
  nothing).
- The quarterly `universe_refresh` (first Saturday of January) shares the rate limit; the history should be in
  well before then.
