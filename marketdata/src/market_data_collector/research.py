"""
Research helpers: load the collected tables into pandas, on receive time, without look-ahead.

    from market_data_collector import research as r
    book = r.book_frames("data", "binance_usdm", "BTCUSDT", start="2026-10-26 15:00",
                         end="2026-10-26 16:00", every="1s", levels=5)
    trades = r.trades("data", "binance_usdm", "BTCUSDT", start=..., end=...)

The one rule: every value at time t was *received* at or before t. book_frames samples the
book "as of" each grid time using recv_ts_ns, and joins use pd.merge_asof backward. Exchange
timestamps are kept as columns for diagnostics, never as the time index.

Prices here are floats in exchange units (price_ticks * tick_size). That is fine for
analysis outputs; the stored data stays integer, and anything that needs exact equality
(book keys, matching levels) must use the tick columns.

Book reconstruction cost: O(rows) Python work and memory over the depth rows read, plus
O(levels) per grid point. Binance BTC has ~4 million depth rows an hour (measured on a quiet
evening, 2026-12-24), so read a few hours at a time, never a whole day. Every hourly file
starts with a checkpoint, so start can be any time.
"""

from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.dataset as ds
from sortedcontainers import SortedDict

from market_data_collector.storage import NS_PER_HOUR

TimeLike = str | datetime | int  # pd.Timestamp is a datetime


def to_ns(value: TimeLike) -> int:
    """UTC time (string, datetime, Timestamp, or int ns) -> nanoseconds since the epoch."""
    if isinstance(value, int):
        return value
    stamp = pd.Timestamp(value)
    stamp = stamp.tz_localize(UTC) if stamp.tzinfo is None else stamp.tz_convert(UTC)
    return int(stamp.value)


def _dates(start_ns: int, end_ns: int) -> list[str]:
    days = pd.date_range(
        pd.Timestamp(start_ns, tz=UTC).normalize(), pd.Timestamp(end_ns - 1, tz=UTC), freq="D"
    )
    return [d.strftime("%Y-%m-%d") for d in days]


def scan(
    root: str | Path,
    table: str,
    venue: str,
    symbol: str | None = None,
    start: TimeLike | None = None,
    end: TimeLike | None = None,
    book: str | None = None,
    columns: list[str] | None = None,
) -> pd.DataFrame:
    """
    Rows of one table with recv_ts_ns in [start, end), in file order (= receive order within
    a partition). Partition pruning on venue, symbol, book and date keeps reads small.
    """
    path = Path(root) / "parquet" / table
    if not path.exists():
        return pd.DataFrame()
    dataset = ds.dataset(path, partitioning="hive")
    expr = ds.field("venue") == venue
    if symbol is not None:
        expr &= ds.field("symbol") == symbol
    if book is not None:
        expr &= ds.field("book") == book
    if start is not None and end is not None:
        start_ns, end_ns = to_ns(start), to_ns(end)
        expr &= ds.field("date").isin(_dates(start_ns, end_ns))
        expr &= (ds.field("recv_ts_ns") >= start_ns) & (ds.field("recv_ts_ns") < end_ns)
    return dataset.to_table(filter=expr, columns=columns).to_pandas()


def _units(grid: pd.Series) -> np.ndarray:
    """
    Tick or step size of each row as a float. Each distinct size is converted once: a whole
    file usually has one. O(rows), vectorised.
    """
    codes, sizes = pd.factorize(grid)
    units: np.ndarray = np.array([float(Decimal(size)) for size in sizes])[codes]
    return units


def _with_prices(frame: pd.DataFrame, pairs: dict[str, str], grid: str) -> pd.DataFrame:
    """Add float price/qty columns from tick/step columns (grid may differ per row)."""
    if frame.empty:
        return frame
    unit = _units(frame[grid])
    for out, ticks in pairs.items():
        frame[out] = frame[ticks] * unit
    return frame


def trades(
    root: str | Path, venue: str, symbol: str, start: TimeLike, end: TimeLike
) -> pd.DataFrame:
    """Trades with time (UTC, receive), price, qty, aggressor (+1 buy, -1 sell), signed_qty."""
    frame = scan(root, "trades", venue, symbol, start, end)
    frame = _with_prices(frame, {"price": "price_ticks"}, "tick_size")
    frame = _with_prices(frame, {"qty": "qty_steps"}, "step_size")
    if not frame.empty:
        frame["signed_qty"] = frame["qty"] * frame["aggressor"]
        frame["time"] = pd.to_datetime(frame["recv_ts_ns"], utc=True)
    return frame


def bbo(root: str | Path, venue: str, symbol: str, start: TimeLike, end: TimeLike) -> pd.DataFrame:
    """Best bid/ask messages with time (receive), bid, ask, sizes, mid, spread."""
    frame = scan(root, "bbo", venue, symbol, start, end)
    frame = _with_prices(frame, {"bid": "bid_price_ticks", "ask": "ask_price_ticks"}, "tick_size")
    sizes = {"bid_qty": "bid_qty_steps", "ask_qty": "ask_qty_steps"}
    frame = _with_prices(frame, sizes, "step_size")
    if not frame.empty:
        frame["mid"] = (frame["bid"] + frame["ask"]) / 2
        frame["spread"] = frame["ask"] - frame["bid"]
        frame["time"] = pd.to_datetime(frame["recv_ts_ns"], utc=True)
    return frame


def funding(
    root: str | Path, venue: str, symbol: str, start: TimeLike, end: TimeLike
) -> pd.DataFrame:
    """Mark/index/funding messages; decimal columns converted to float for analysis."""
    frame = scan(root, "funding", venue, symbol, start, end)
    for column in ("mark_px", "index_px", "mid_px", "funding_rate", "premium", "open_interest"):
        if column in frame:
            frame[column] = frame[column].astype(float)
    if not frame.empty:
        frame["time"] = pd.to_datetime(frame["recv_ts_ns"], utc=True)
    return frame


# Depth has 17 columns; rebuilding a book needs these. The rest would only fill memory.
BOOK_COLUMNS = [
    "recv_ts_ns",
    "final_update_id",
    "side",
    "price_ticks",
    "qty_steps",
    "is_snapshot",
    "tick_size",
    "step_size",
]

Message = tuple[int, bool, float, float, np.ndarray, np.ndarray, np.ndarray]


def _messages(depth: pd.DataFrame) -> Iterator[Message]:
    """Group consecutive depth rows into messages: (recv_ts_ns, is_snapshot, tick, step,
    side, px, qty)."""
    ts = depth["recv_ts_ns"].to_numpy()
    snap = depth["is_snapshot"].to_numpy()
    final = depth["final_update_id"].fillna(-1).to_numpy()
    tick, step = _units(depth["tick_size"]), _units(depth["step_size"])
    side, px, qty = (depth[c].to_numpy() for c in ("side", "price_ticks", "qty_steps"))
    change = np.flatnonzero(
        (ts[1:] != ts[:-1]) | (snap[1:] != snap[:-1]) | (final[1:] != final[:-1])
    )
    bounds = [0, *(change + 1).tolist(), len(ts)]
    for lo, hi in pairwise(bounds):
        grid = float(tick[lo]), float(step[lo])
        yield int(ts[lo]), bool(snap[lo]), *grid, side[lo:hi], px[lo:hi], qty[lo:hi]


def book_frames(
    root: str | Path,
    venue: str,
    symbol: str,
    book: str,
    start: TimeLike,
    end: TimeLike,
    every: str = "1s",
    levels: int = 5,
) -> pd.DataFrame:
    """
    The book's top `levels` per side sampled every `every` on receive time, in [start, end).
    Row t holds the book after every message received at or before t (no look-ahead).
    Columns bid_px_1..n, bid_qty_1..n, ask_px_1..n, ask_qty_1..n (floats), mid, spread.
    Rows are NaN while the book was down (status table) or before its first snapshot.
    """
    start_ns, end_ns = to_ns(start), to_ns(end)
    hour_start = start_ns // NS_PER_HOUR * NS_PER_HOUR  # files start with a checkpoint
    depth = scan(root, "depth", venue, symbol, hour_start, end_ns, book, BOOK_COLUMNS)
    status = scan(root, "status", venue, symbol, hour_start - 2 * NS_PER_HOUR, end_ns)
    if not status.empty:
        status = status[status["book"] == book]
    grid = pd.date_range(
        pd.Timestamp(start_ns, tz=UTC), pd.Timestamp(end_ns, tz=UTC), freq=every, inclusive="left"
    )
    grid_ns = grid.asi8
    out = np.full((len(grid_ns), 4 * levels), np.nan)
    if depth.empty:
        return _frame(grid, out, levels)

    # Times at which the book stops being valid (down) until its next snapshot block.
    downs = np.array([], dtype=np.int64)
    if not status.empty:
        downs = np.sort(status.loc[status["state"] == "down", "recv_ts_ns"].to_numpy())
    bids: SortedDict = SortedDict()
    asks: SortedDict = SortedDict()
    # The grid of the levels held now. The exchange can change it: the book then goes down and
    # restarts from a snapshot, so all levels in the book always share one grid.
    tick = step = np.nan
    valid = False
    g = 0  # next grid index to fill
    d = 0  # next down event

    def fill_until(ts: int) -> None:
        """Write the current book into every grid row before ts."""
        nonlocal g
        while g < len(grid_ns) and grid_ns[g] < ts:
            if valid:
                out[g] = _top(bids, asks, levels, tick, step)
            g += 1

    for ts, is_snapshot, new_tick, new_step, side, px, qty in _messages(depth):
        while d < len(downs) and downs[d] <= ts:
            fill_until(int(downs[d]))
            valid = False
            d += 1
        fill_until(ts)
        if is_snapshot:  # every snapshot message restates the whole book
            bids.clear()
            asks.clear()
            tick, step = new_tick, new_step
        for s, p, q in zip(side.tolist(), px.tolist(), qty.tolist(), strict=True):
            target = bids if s == 1 else asks
            if q == 0:
                target.pop(p, None)
            else:
                target[p] = q
        if is_snapshot:
            valid = True
    while d < len(downs) and downs[d] < end_ns:
        fill_until(int(downs[d]))
        valid = False
        d += 1
    fill_until(end_ns)
    return _frame(grid, out, levels)


def _top(bids: SortedDict, asks: SortedDict, levels: int, tick: float, step: float) -> np.ndarray:
    row = np.full(4 * levels, np.nan)
    for i, (p, q) in enumerate(reversed(bids.items()[-levels:])):
        row[i], row[levels + i] = p * tick, q * step
    for i, (p, q) in enumerate(asks.items()[:levels]):
        row[2 * levels + i], row[3 * levels + i] = p * tick, q * step
    return row


def _frame(grid: pd.DatetimeIndex, values: np.ndarray, levels: int) -> pd.DataFrame:
    names = [
        f"{side}_{what}_{i}"
        for side in ("bid", "ask")
        for what in ("px", "qty")
        for i in range(1, levels + 1)
    ]
    frame = pd.DataFrame(values, index=grid, columns=names)
    frame.index.name = "time"
    frame["mid"] = (frame["bid_px_1"] + frame["ask_px_1"]) / 2
    frame["spread"] = frame["ask_px_1"] - frame["bid_px_1"]
    return frame


def asof(left: pd.DataFrame, right: pd.DataFrame, on: str = "time", **kwargs: Any) -> pd.DataFrame:
    """
    Join right onto left: each left row gets the last right row received at or before it
    (pd.merge_asof backward), so no future information leaks in.
    """
    left_sorted = left.sort_values(on) if on in left else left.sort_index()
    right_sorted = right.sort_values(on)
    if on in left_sorted:
        return pd.merge_asof(left_sorted, right_sorted, on=on, direction="backward", **kwargs)
    return pd.merge_asof(
        left_sorted, right_sorted, left_index=True, right_on=on, direction="backward", **kwargs
    )
