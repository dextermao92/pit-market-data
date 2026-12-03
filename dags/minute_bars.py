from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from pit.minute_bars import backfill
from pit.notify import CALLBACKS, send

CONFIG = "/opt/airflow/config/alpaca_bars.toml"


@dag(
    # Every evening after eod (17:30 ET, a few minutes): US night is Australian daytime. Each run fetches until
    # the next collection window (08:00 ET on a session day, so a Friday run goes on through the weekend) and
    # resumes from the markers; once everything through the last full month is held, a run only fetches the
    # month that just closed.
    schedule="30 18 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    default_args=CALLBACKS,
)
def minute_bars():
    """Whole-market 1-minute bars with extended hours (Stage 2 P2, pit.minute_bars): every security the universe
    ever marks eligible, over its whole life, newest month first."""
    @task(execution_timeout=timedelta(hours=66))
    def backfill_minute_bars() -> dict:
        return backfill(CONFIG)

    @task
    def minute_summary(stats: dict) -> str:
        if not stats["batches"] and not stats["failed"]:
            return "idle"   # nothing new: no message
        level = "warn" if stats["failed"] else "ok"
        done = stats["symbol_months"] - stats["symbol_months_left"]
        fields = [("📊 本次拉取", f"{stats['rows']:,} 根 · {stats['batches']:,} 批 · {stats['pages']:,} 次请求", True),
                  ("⏱️ 用时", f"{stats['minutes'] / 60:.1f} 小时", True),
                  ("📈 总进度", f"{done:,} / {stats['symbol_months']:,} 个代码-月份"
                               f"（{done / max(stats['symbol_months'], 1):.0%}）", True),
                  ("❗ 失败批次", f"{stats['failed']}（下次运行会重试）" if stats["failed"] else "0", True)]
        if stats["stopped"]:
            fields.append(("⏸️ 到点暂停", "已在美股采集时段（开盘前 90 分钟起）之前停下；今晚 18:30 ET 自动续传", False))
        title = "📈 1 分钟线回补" + ("完成" if not stats["symbol_months_left"] else "暂停" if stats["stopped"] else "本轮结束")
        send(title, "全市场 1 分钟 bar（含盘前盘后），按代码和月份拉取", fields, level)
        return level

    minute_summary(backfill_minute_bars())


minute_bars()
