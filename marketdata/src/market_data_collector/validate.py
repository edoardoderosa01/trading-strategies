"""
Daily data-quality report per venue / symbol / book, computed from the parquet tables.

    uv run market-data-validate data --venue binance_usdm --date 2026-10-26

Everything is derived from what the collector recorded, so a reviewer can rerun it:
- uptime: share of the day each book was live, from the status table. A live interval ends
  at the next status row, or at the book's last depth row if the process died without one;
- resyncs: "down" transitions by cause, and resync latency (down -> live);
- silences: gaps between consecutive depth messages while live (silent disconnects);
- integrity: duplicate Binance update ids (must be 0), aggregate-trade id jumps (missed
  trades), REST-consistency mismatches (must be 0), crossed feeds received (Hyperliquid);
- latency: recv - exch time percentiles. They include the local clock offset, so they are
  only meaningful on a disciplined clock (chrony, slice 8).

Exit code 1 if a hard criterion fails (spec section 9), so it can run in CI or cron.
"""

import argparse
import json
import sys
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from market_data_collector.config import DATA_DIR

NS_PER_S = 1_000_000_000
DAY_NS = 86_400 * NS_PER_S
SILENCE_S = {"full": 5.0, "top5": 5.0, "top20": 20.0}  # gap between depth messages to report
UPTIME_TARGET_PCT = 99.5
# "down" reasons that are part of normal operation, not data-quality events.
ROUTINE_REASONS = ("start", "connect", "disconnect: shutdown", "disconnect: stopped")


@dataclass
class BookReport:
    venue: str
    symbol: str
    book: str
    uptime_pct: float
    live_seconds: float
    resyncs: dict[str, int]
    resync_latency_s: dict[str, float]
    silences: int
    longest_silence_s: float
    depth_messages: int
    duplicate_update_ids: int | None
    stale_events: int
    crossed_feed_events: int
    latency_ms: dict[str, float]


@dataclass
class SymbolReport:
    venue: str
    symbol: str
    trades: int
    trade_id_jumps: int | None
    missed_trade_ids: int | None
    checks: int
    check_levels_compared: int
    check_mismatches: int
    bbo_messages: int
    funding_messages: int
    latency_ms: dict[str, dict[str, float]] = field(default_factory=dict)


def day_bounds(day: date) -> tuple[int, int]:
    start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) * NS_PER_S
    return start, start + DAY_NS


def load(root: Path, table: str, venue: str, days: list[date]) -> pd.DataFrame:
    """Rows of one table for a venue on the given UTC dates (partition pruning on date)."""
    path = root / "parquet" / table
    if not path.exists():
        return pd.DataFrame()
    dataset = ds.dataset(path, partitioning="hive")
    names = set(dataset.schema.names)
    if "date" not in names:
        return pd.DataFrame()
    wanted = [d.isoformat() for d in days]
    expr = (ds.field("venue") == venue) & ds.field("date").isin(wanted)
    return dataset.to_table(filter=expr).to_pandas()


def percentiles(values: pd.Series) -> dict[str, float]:
    if values.empty:
        return {}
    quantiles = values.quantile([0.5, 0.99])
    return {
        "p50": round(float(quantiles[0.5]), 1),
        "p99": round(float(quantiles[0.99]), 1),
        "max": round(float(values.max()), 1),
    }


def live_intervals(
    status: pd.DataFrame, depth_ts: pd.Series, start: int, end: int
) -> list[tuple[int, int]]:
    """
    [begin, end) intervals during which one book was live, clipped to the day. depth_ts:
    sorted receive times of that book's depth rows, used to end an interval that has no
    closing status row (process killed) at the last data actually received.
    """
    rows = status.sort_values("recv_ts_ns", kind="stable")
    intervals = []
    transitions = rows[rows["state"].isin(["down", "buffering", "live"])]
    times, states = transitions["recv_ts_ns"].to_numpy(), transitions["state"].to_numpy()
    reasons = transitions["reason"].to_numpy()
    depth = depth_ts.to_numpy()
    for i, state in enumerate(states):
        if state != "live":
            continue
        begin = int(times[i])
        close = int(times[i + 1]) if i + 1 < len(times) else end
        # No closing row from this process (it was killed, or is still running): the book
        # was demonstrably alive only until its last depth row.
        if i + 1 >= len(times) or reasons[i + 1] == "start":
            j = depth.searchsorted(close, side="left") - 1
            last_seen = int(depth[j]) if j >= 0 and depth[j] >= begin else begin
            close = min(close, last_seen + NS_PER_S)
        lo, hi = max(begin, start), min(close, end)
        if hi > lo:
            intervals.append((lo, hi))
    return intervals


def reason_class(reason: str) -> str:
    if reason.startswith(ROUTINE_REASONS):
        return "routine"
    if reason.startswith("disconnect"):
        return "connection"
    for cls in ("OrderBookGapError", "MessageParseError", "InstrumentError", "snapshot older"):
        if cls in reason:
            return {"snapshot older": "snapshot_misaligned"}.get(cls, cls)
    return "other"


def book_report(
    venue: str,
    symbol: str,
    book: str,
    status: pd.DataFrame,
    depth: pd.DataFrame,
    start: int,
    end: int,
) -> BookReport:
    status = status.sort_values("recv_ts_ns", kind="stable")
    messages = (
        depth.drop_duplicates(["recv_ts_ns", "final_update_id"])
        .sort_values("recv_ts_ns", kind="stable")
        .reset_index(drop=True)
    )
    in_day = messages[(messages["recv_ts_ns"] >= start) & (messages["recv_ts_ns"] < end)]
    intervals = live_intervals(status, messages["recv_ts_ns"], start, end)
    live_ns = sum(hi - lo for lo, hi in intervals)

    downs = status[(status["state"] == "down") & status["recv_ts_ns"].between(start, end - 1)]
    resyncs: dict[str, int] = {}
    for reason in downs["reason"]:
        cls = reason_class(str(reason))
        if cls != "routine":
            resyncs[cls] = resyncs.get(cls, 0) + 1

    latencies = []
    times, states = status["recv_ts_ns"].to_numpy(), status["state"].to_numpy()
    for i, state in enumerate(states):
        if state == "down" and start <= times[i] < end:
            following = [k for k in range(i + 1, len(states)) if states[k] == "live"]
            if following:
                latencies.append((times[following[0]] - times[i]) / NS_PER_S)
    resync_latency = percentiles(pd.Series(latencies, dtype=float))

    # Silences: gaps between consecutive depth messages inside live intervals.
    silences, longest = 0, 0.0
    ts = in_day["recv_ts_ns"].to_numpy()
    threshold = SILENCE_S.get(book, 5.0) * NS_PER_S
    for lo, hi in intervals:
        inside = ts[(ts >= lo) & (ts < hi)]
        gaps = np.diff(np.concatenate(([lo], inside, [hi])))
        silences += int((gaps > threshold).sum())
        longest = max(longest, float(gaps.max()) / NS_PER_S)

    duplicates = None
    deltas = in_day[~in_day["is_snapshot"]]
    if deltas["final_update_id"].notna().any():
        duplicates = int(deltas["final_update_id"].duplicated().sum())

    day_status = status[status["recv_ts_ns"].between(start, end - 1)]
    exch = in_day["exch_event_ts_ms"].dropna()
    latency = in_day.loc[exch.index, "recv_ts_ns"] // 1_000_000 - exch
    return BookReport(
        venue=venue,
        symbol=symbol,
        book=book,
        uptime_pct=round(100 * live_ns / DAY_NS, 3),
        live_seconds=round(live_ns / NS_PER_S, 1),
        resyncs=resyncs,
        resync_latency_s=resync_latency,
        silences=silences,
        longest_silence_s=round(longest, 1),
        depth_messages=len(in_day),
        duplicate_update_ids=duplicates,
        stale_events=int((day_status["state"] == "stale").sum()),
        crossed_feed_events=int((day_status["state"] == "crossed_feed").sum()),
        latency_ms=percentiles(latency.astype(float)),
    )


def symbol_report(
    venue: str,
    symbol: str,
    trades: pd.DataFrame,
    checks: pd.DataFrame,
    bbo: pd.DataFrame,
    funding: pd.DataFrame,
) -> SymbolReport:
    jumps = missed = None
    if venue == "binance_usdm" and not trades.empty:
        ids = trades.sort_values("recv_ts_ns", kind="stable")["trade_id"].diff().dropna()
        jumps = int((ids != 1).sum())
        missed = int((ids[ids > 1] - 1).sum())
    latency: dict[str, dict[str, float]] = {}
    sources = (("trades", trades, "exch_trade_ts_ms"), ("bbo", bbo, "exch_event_ts_ms"))
    for name, frame, column in sources:
        if not frame.empty and frame[column].notna().any():
            exch = frame[column].dropna()
            latency[name] = percentiles(
                (frame.loc[exch.index, "recv_ts_ns"] // 1_000_000 - exch).astype(float)
            )
    return SymbolReport(
        venue=venue,
        symbol=symbol,
        trades=len(trades),
        trade_id_jumps=jumps,
        missed_trade_ids=missed,
        checks=len(checks),
        check_levels_compared=int(checks["levels_compared"].sum()) if len(checks) else 0,
        check_mismatches=int(checks["mismatches"].sum()) if len(checks) else 0,
        bbo_messages=len(bbo),
        funding_messages=len(funding),
        latency_ms=latency,
    )


def _in_day(frame: pd.DataFrame, symbol: str, start: int, end: int) -> pd.DataFrame:
    if frame.empty:
        return frame
    rows = frame[(frame["symbol"] == symbol) & frame["recv_ts_ns"].between(start, end - 1)]
    return rows


def report(root: Path, venue: str, day: date) -> dict[str, Any]:
    """The full report for one venue and UTC day, as a JSON-ready dict."""
    start, end = day_bounds(day)
    days = [day - timedelta(days=1), day]  # the previous day holds the state at midnight
    status = load(root, "status", venue, days)
    depth = load(root, "depth", venue, days)
    other = {t: load(root, t, venue, [day]) for t in ("trades", "checks", "bbo", "funding")}

    books = []
    if not status.empty:
        for (symbol, book), rows in status.groupby(["symbol", "book"], observed=True):
            book_depth = (
                depth[(depth["symbol"] == symbol) & (depth["book"] == book)]
                if not depth.empty
                else pd.DataFrame(columns=["recv_ts_ns", "final_update_id", "is_snapshot",
                                           "exch_event_ts_ms"])
            )  # fmt: skip
            books.append(book_report(venue, str(symbol), str(book), rows, book_depth, start, end))
    symbols = sorted({b.symbol for b in books})
    per_symbol = [
        symbol_report(venue, s, *(_in_day(other[t], s, start, end) for t in other)) for s in symbols
    ]
    failures = []
    for b in books:
        if b.uptime_pct < UPTIME_TARGET_PCT:
            failures.append(f"{b.symbol} {b.book}: uptime {b.uptime_pct} % < {UPTIME_TARGET_PCT} %")
        if b.duplicate_update_ids:
            failures.append(f"{b.symbol} {b.book}: {b.duplicate_update_ids} duplicate update ids")
    for s in per_symbol:
        if s.check_mismatches:
            failures.append(f"{s.symbol}: {s.check_mismatches} REST-consistency mismatches")
    return {
        "venue": venue,
        "date": day.isoformat(),
        "books": [asdict(b) for b in books],
        "symbols": [asdict(s) for s in per_symbol],
        "failures": failures,
        "passed": not failures,
    }


def render(result: dict[str, Any]) -> str:
    """Human-readable report."""
    lines = [f"Data quality: {result['venue']} {result['date']} (UTC)", ""]
    lines.append(
        f"{'symbol':10} {'book':6} {'uptime %':>9} {'msgs':>9} {'resyncs':>8} "
        f"{'silences':>8} {'dup ids':>7} {'stale':>5} {'recv-exch p50/p99 ms':>21}"
    )
    for b in result["books"]:
        lat = b["latency_ms"]
        lat_text = f"{lat.get('p50', '-')}/{lat.get('p99', '-')}"
        dup = "-" if b["duplicate_update_ids"] is None else b["duplicate_update_ids"]
        lines.append(
            f"{b['symbol']:10} {b['book']:6} {b['uptime_pct']:9.3f} {b['depth_messages']:9} "
            f"{sum(b['resyncs'].values()):8} {b['silences']:8} {dup!s:>7} {b['stale_events']:5} "
            f"{lat_text:>21}"
        )
    lines.append("")
    lines.append(
        f"{'symbol':10} {'trades':>9} {'id jumps':>8} {'missed':>8} {'checks':>6} "
        f"{'levels':>7} {'mismatch':>8} {'bbo':>9} {'funding':>7}"
    )
    for s in result["symbols"]:
        jumps = "-" if s["trade_id_jumps"] is None else s["trade_id_jumps"]
        missed = "-" if s["missed_trade_ids"] is None else s["missed_trade_ids"]
        lines.append(
            f"{s['symbol']:10} {s['trades']:9} {jumps!s:>8} {missed!s:>8} {s['checks']:6} "
            f"{s['check_levels_compared']:7} {s['check_mismatches']:8} {s['bbo_messages']:9} "
            f"{s['funding_messages']:7}"
        )
    lines.append("")
    lines.append("PASS" if result["passed"] else "FAIL: " + "; ".join(result["failures"]))
    return "\n".join(lines)


def cli(argv: list[str] | None = None) -> None:
    """Console-script entry point (`uv run market-data-validate`)."""
    parser = argparse.ArgumentParser(description="Daily data-quality report.")
    parser.add_argument("root", type=Path, nargs="?", default=DATA_DIR)
    parser.add_argument("--venue", default="binance_usdm")
    parser.add_argument("--date", type=date.fromisoformat, help="UTC date (default: yesterday)")
    parser.add_argument("--json", type=Path, help="also write the report as JSON here")
    args = parser.parse_args(argv)
    day = args.date or (datetime.now(UTC).date() - timedelta(days=1))
    result = report(args.root, args.venue, day)
    print(render(result))  # noqa: T201 - this is a command-line report
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(result, indent=2))
    sys.exit(0 if result["passed"] else 1)
