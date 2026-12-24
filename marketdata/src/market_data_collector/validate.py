"""
Daily data-quality report per venue / symbol / book, computed from what was recorded.

    uv run market-data-validate data --venue binance_usdm --date 2026-10-26

Everything is derived from the archive, so a reviewer can rerun it:
- completeness: what the collector was asked to record (the "start" record of each run in the
  raw archive) against what is in the tables. A day or a stream without data fails;
- uptime: share of the day each book was live, from the status table. A live interval ends
  at the next status row, or at the book's last depth row if the process died without one;
- resyncs: "down" transitions by cause, and resync latency (down -> live);
- silences: gaps between consecutive depth messages while live (silent disconnects);
- integrity: duplicate Binance update ids (must be 0), aggregate-trade ids missed while the
  book was live (must be 0), REST-consistency mismatches (must be 0), crossed feeds received
  (Hyperliquid);
- latency: recv - exch time percentiles. They include the local clock offset, so they are
  only meaningful on a disciplined clock (chrony).

Files are read 100,000 rows at a time, only the columns needed. A day of BTC depth is ~100
million rows (one per price level), so it is reduced to one entry per message while reading.
Time: O(rows of the day). Memory: O(depth messages + trades of one symbol), the largest being
~1 million depth messages a day per Binance book.

Exit code 1 if a hard criterion fails, so it can run in CI or cron.
"""

import argparse
import json
import sys
from collections import Counter
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq

from market_data_collector.config import DATA_DIR
from market_data_collector.storage import file_date, raw_runs, read_raw

NS_PER_S = 1_000_000_000
DAY_NS = 86_400 * NS_PER_S
# Gap between depth messages to report. top20 arrives every ~18 s (measured 2026-12-24).
SILENCE_S = {"full": 5.0, "top5": 5.0, "top20": 60.0}
UPTIME_TARGET_PCT = 99.5
# "down" reasons that are part of normal operation, not data-quality events.
ROUTINE_REASONS = ("start", "connect", "disconnect: shutdown", "disconnect: stopped")
READ_ROWS = 100_000  # rows held in memory at a time
NULL = -1  # stands for a missing integer in the arrays below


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
    missed_while_live: int | None  # not explained by a disconnect: lost messages
    checks: int
    check_levels_compared: int
    check_mismatches: int
    bbo_messages: int
    funding_messages: int
    latency_ms: dict[str, dict[str, float]] = field(default_factory=dict)


def day_bounds(day: date) -> tuple[int, int]:
    start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) * NS_PER_S
    return start, start + DAY_NS


# --- what should be there ---


@dataclass
class Expected:
    """What the runs that recorded on one day were asked to record."""

    streams: dict[str, set[str]]  # symbol -> stream kinds
    first_day: date  # when the oldest of these runs started


def expected(root: Path, venue: str, day: date) -> Expected | None:
    """From the "start" record of every run with raw data on the day; None if there is none."""
    result: Expected | None = None
    for files in raw_runs(root, venue).values():
        if all(file_date(path) != day for path in files):
            continue
        first = next(read_raw(files[0]), None)
        if first is None or first["kind"] != "start":
            continue
        start = json.loads(first["data"])
        result = result or Expected({}, day)
        result.first_day = min(result.first_day, file_date(files[0]))
        for symbol in start["symbols"]:
            result.streams.setdefault(symbol, set()).update(start["streams"])
    return result


# --- reading ---


def table_files(root: Path, table: str, venue: str, day: date) -> dict[tuple[str, str], list[Path]]:
    """(symbol, book) -> the day's files in time order. book is "" for tables without one."""
    base = root / "parquet" / table / f"venue={venue}"
    files: dict[tuple[str, str], list[Path]] = {}
    for path in sorted(base.glob(f"symbol=*/**/date={day.isoformat()}/*.parquet")):
        keys = dict(part.split("=", 1) for part in path.relative_to(base).parts[:-1])
        files.setdefault((keys["symbol"], keys.get("book", "")), []).append(path)
    return files


def batches(paths: list[Path], columns: list[str]) -> Iterator[list[np.ndarray]]:
    """Columns as arrays, READ_ROWS at a time; missing integers become NULL."""
    for path in paths:
        with pq.ParquetFile(path) as file:
            for batch in file.iter_batches(READ_ROWS, columns=columns):
                arrays = [batch.column(batch.schema.get_field_index(name)) for name in columns]
                yield [
                    (pc.fill_null(a, NULL) if a.null_count else a).to_numpy(zero_copy_only=False)
                    for a in arrays
                ]


def small_table(root: Path, table: str, venue: str, days: list[date]) -> pd.DataFrame:
    """All rows of a table with few rows per day (status, checks)."""
    frames = [
        pq.ParquetFile(path).read().to_pandas()
        for day in days
        for paths in table_files(root, table, venue, day).values()
        for path in paths
    ]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


@dataclass
class DepthMessages:
    """One entry per depth message, in receive order."""

    recv_ts_ns: np.ndarray
    final_update_id: np.ndarray
    is_snapshot: np.ndarray
    exch_event_ts_ms: np.ndarray


def depth_messages(paths: list[Path], start: int, end: int) -> DepthMessages:
    """Reduce depth rows (one per price level) to messages received in [start, end)."""
    columns = ["recv_ts_ns", "final_update_id", "is_snapshot", "exch_event_ts_ms"]
    kept: list[list[np.ndarray]] = [[np.empty(0, np.int64)] for _ in columns]
    last = (NULL, NULL)  # key of the previous row, which may be in the previous batch
    for arrays in batches(paths, columns):
        ts, final = arrays[0], arrays[1]
        if not len(ts):
            continue
        first = np.ones(len(ts), dtype=bool)
        first[1:] = (ts[1:] != ts[:-1]) | (final[1:] != final[:-1])
        first[0] = (int(ts[0]), int(final[0])) != last
        last = (int(ts[-1]), int(final[-1]))
        first &= (ts >= start) & (ts < end)
        for column, values in zip(kept, arrays, strict=True):
            column.append(values[first])
    recv, final_id, snapshot, exch = (np.concatenate(column) for column in kept)
    order = np.argsort(recv, kind="stable")  # already sorted unless the clock stepped back
    return DepthMessages(recv[order], final_id[order], snapshot[order].astype(bool), exch[order])


class LatencyHistogram:
    """Exact percentiles of integer milliseconds. O(distinct values) memory, not O(messages)."""

    def __init__(self) -> None:
        self._counts: Counter[int] = Counter()

    def add(self, recv_ts_ns: np.ndarray, exch_ms: np.ndarray) -> None:
        known = exch_ms != NULL
        values, counts = np.unique(
            recv_ts_ns[known] // 1_000_000 - exch_ms[known], return_counts=True
        )
        self._counts.update(dict(zip(values.tolist(), counts.tolist(), strict=True)))

    def percentiles(self) -> dict[str, float]:
        if not self._counts:
            return {}
        values = sorted(self._counts)
        cumulative = np.cumsum([self._counts[value] for value in values])
        ranks = {"p50": 0.5, "p99": 0.99, "max": 1.0}
        return {
            name: float(values[int(np.searchsorted(cumulative, q * cumulative[-1]))])
            for name, q in ranks.items()
        }


# --- metrics ---


def percentiles(values: list[float]) -> dict[str, float]:
    if not values:
        return {}
    p50, p99 = np.quantile(values, [0.5, 0.99])
    return {"p50": round(float(p50), 1), "p99": round(float(p99), 1), "max": round(max(values), 1)}


def live_intervals(
    status: pd.DataFrame, depth_ts: np.ndarray, start: int, end: int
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
    for i, state in enumerate(states):
        if state != "live":
            continue
        begin = int(times[i])
        close = int(times[i + 1]) if i + 1 < len(times) else end
        # No closing row from this process (it was killed, or is still running): the book
        # was demonstrably alive only until its last depth row.
        if i + 1 >= len(times) or reasons[i + 1] == "start":
            j = depth_ts.searchsorted(close, side="left") - 1
            last_seen = int(depth_ts[j]) if j >= 0 and depth_ts[j] >= begin else begin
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
    depth: DepthMessages,
    start: int,
    end: int,
) -> tuple[BookReport, list[tuple[int, int]]]:
    """The report of one book, and its live intervals within the day."""
    status = status.sort_values("recv_ts_ns", kind="stable")
    ts = depth.recv_ts_ns
    intervals = live_intervals(status, ts, start, end)
    live_ns = sum(hi - lo for lo, hi in intervals)

    downs = status[(status["state"] == "down") & status["recv_ts_ns"].between(start, end - 1)]
    resyncs = Counter(reason_class(str(reason)) for reason in downs["reason"])
    del resyncs["routine"]

    # Resync latency: from each "down" to the next "live". Backwards, so it is one pass.
    latencies: list[float] = []
    next_live: int | None = None
    rows = list(zip(status["recv_ts_ns"].tolist(), status["state"].tolist(), strict=True))
    for when, state in reversed(rows):
        if state == "live":
            next_live = when
        elif state == "down" and start <= when < end and next_live is not None:
            latencies.append((next_live - when) / NS_PER_S)

    # Silences: gaps between consecutive depth messages inside live intervals.
    silences, longest = 0, 0.0
    threshold = SILENCE_S.get(book, 5.0) * NS_PER_S
    for lo, hi in intervals:
        inside = ts[ts.searchsorted(lo) : ts.searchsorted(hi)]
        gaps = np.diff(np.concatenate(([lo], inside, [hi])))
        silences += int((gaps > threshold).sum())
        longest = max(longest, float(gaps.max()) / NS_PER_S)

    update_ids = depth.final_update_id[~depth.is_snapshot & (depth.final_update_id != NULL)]
    duplicates = len(update_ids) - len(np.unique(update_ids)) if len(update_ids) else None

    latency = LatencyHistogram()
    latency.add(ts, depth.exch_event_ts_ms)
    states = status.loc[status["recv_ts_ns"].between(start, end - 1), "state"]
    result = BookReport(
        venue=venue,
        symbol=symbol,
        book=book,
        uptime_pct=round(100 * live_ns / DAY_NS, 3),
        live_seconds=round(live_ns / NS_PER_S, 1),
        resyncs=dict(resyncs),
        resync_latency_s=percentiles(latencies),
        silences=silences,
        longest_silence_s=round(longest, 1),
        depth_messages=len(ts),
        duplicate_update_ids=duplicates,
        stale_events=int((states == "stale").sum()),
        crossed_feed_events=int((states == "crossed_feed").sum()),
        latency_ms=latency.percentiles(),
    )
    return result, intervals


def trade_id_gaps(
    ts: np.ndarray, ids: np.ndarray, live: list[tuple[int, int]]
) -> tuple[int, int, int]:
    """
    (jumps, missed ids, missed ids while live) in consecutive aggregate-trade ids. A gap is
    "while live" if the trades on both sides of it fall in one live interval of the book: no
    disconnect explains it, so messages were lost.
    """
    steps = np.diff(ids)
    missed = np.maximum(steps - 1, 0)
    unexplained = 0
    for i in np.flatnonzero(missed).tolist():
        if any(lo <= ts[i] and ts[i + 1] < hi for lo, hi in live):
            unexplained += int(missed[i])
    return int((steps != 1).sum()), int(missed.sum()), unexplained


def symbol_report(
    root: Path,
    venue: str,
    symbol: str,
    day: date,
    checks: pd.DataFrame,
    live: list[tuple[int, int]],
) -> SymbolReport:
    start, end = day_bounds(day)
    exch_columns = {"trades": "exch_trade_ts_ms", "bbo": "exch_event_ts_ms"}
    counts: dict[str, int] = {}
    latency: dict[str, dict[str, float]] = {}
    trade_ts, trade_ids = [np.empty(0, np.int64)], [np.empty(0, np.int64)]
    for table in ("trades", "bbo", "funding"):
        columns = ["recv_ts_ns"]
        if table in exch_columns:
            columns.append(exch_columns[table])
        if table == "trades":
            columns.append("trade_id")
        histogram, count = LatencyHistogram(), 0
        paths = table_files(root, table, venue, day).get((symbol, ""), [])
        for ts, *others in batches(paths, columns):
            in_day = (ts >= start) & (ts < end)
            count += int(in_day.sum())
            if others:
                histogram.add(ts[in_day], others[0][in_day])
            if table == "trades":
                trade_ts.append(ts[in_day])
                trade_ids.append(others[1][in_day])
        counts[table] = count
        if found := histogram.percentiles():
            latency[table] = found
    jumps = missed = unexplained = None
    if venue == "binance_usdm" and counts["trades"]:
        jumps, missed, unexplained = trade_id_gaps(
            np.concatenate(trade_ts), np.concatenate(trade_ids), live
        )
    if not checks.empty:
        in_day = checks["recv_ts_ns"].between(start, end - 1)
        checks = checks[(checks["symbol"] == symbol) & in_day]
    return SymbolReport(
        venue=venue,
        symbol=symbol,
        trades=counts["trades"],
        trade_id_jumps=jumps,
        missed_trade_ids=missed,
        missed_while_live=unexplained,
        checks=len(checks),
        check_levels_compared=int(checks["levels_compared"].sum()) if len(checks) else 0,
        check_mismatches=int(checks["mismatches"].sum()) if len(checks) else 0,
        bbo_messages=counts["bbo"],
        funding_messages=counts["funding"],
        latency_ms=latency,
    )


def missing_streams(
    wanted: Expected, books: list[BookReport], symbols: list[SymbolReport]
) -> list[str]:
    """Streams the collector was asked to record that have no message in the whole day."""
    seen = {(b.symbol, "depth") for b in books if b.depth_messages}
    for s in symbols:
        counts = {"trades": s.trades, "bbo": s.bbo_messages, "funding": s.funding_messages}
        seen |= {(s.symbol, kind) for kind, n in counts.items() if n}
    return [
        f"{symbol}: no {kind} data"
        for symbol, kinds in sorted(wanted.streams.items())
        for kind in sorted(kinds)
        if (symbol, kind) not in seen
    ]


def report(root: Path, venue: str, day: date) -> dict[str, Any]:
    """The full report for one venue and UTC day, as a JSON-ready dict."""
    start, end = day_bounds(day)
    wanted = expected(root, venue, day)
    # Status rows only mark changes, so the state at midnight can be as old as the run.
    first_day = min(wanted.first_day if wanted else day, day - timedelta(days=1))
    days = [first_day + timedelta(days=i) for i in range((day - first_day).days + 1)]
    status = small_table(root, "status", venue, days)
    checks = small_table(root, "checks", venue, [day])
    depth_files = table_files(root, "depth", venue, day)

    books: list[BookReport] = []
    live: dict[str, list[tuple[int, int]]] = {}
    if not status.empty:
        for (symbol, book), rows in status.groupby(["symbol", "book"]):
            if wanted and "depth" not in wanted.streams.get(symbol, set()):
                continue  # books were not requested: being down all day is not a failure
            messages = depth_messages(depth_files.get((symbol, book), []), start, end)
            result, intervals = book_report(venue, symbol, book, rows, messages, start, end)
            books.append(result)
            live.setdefault(symbol, []).extend(intervals)
    names = {b.symbol for b in books} | set(wanted.streams if wanted else ())
    per_symbol = [
        symbol_report(root, venue, s, day, checks, live.get(s, [])) for s in sorted(names)
    ]

    if wanted is None:
        failures = ["no raw data for this day: the collector was not recording"]
    else:
        failures = missing_streams(wanted, books, per_symbol)
    for b in books:
        if b.uptime_pct < UPTIME_TARGET_PCT:
            failures.append(f"{b.symbol} {b.book}: uptime {b.uptime_pct} % < {UPTIME_TARGET_PCT} %")
        if b.duplicate_update_ids:
            failures.append(f"{b.symbol} {b.book}: {b.duplicate_update_ids} duplicate update ids")
    for s in per_symbol:
        if s.missed_while_live:
            failures.append(f"{s.symbol}: {s.missed_while_live} trades missed while live")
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
