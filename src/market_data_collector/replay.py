"""
Rebuild the normalised parquet from the raw archive.

    uv run market-data-replay data/ replayed/

The raw archive is the source of truth; parquet is derived from it. If a parser bug is found
later, or the collector was killed before an hour's parquet was finished, replay regenerates
the parquet from raw. It makes the same decisions as the live consumer, in the same order:
the same translator (binance.py) and the same BookSession, fed with the archived records
instead of the network.

How the live consumer's control flow shows up in the archive:
- "instrument" record: a new attempt starts (fresh book, fresh grid);
- the next "depth" record is the first event, which triggered the snapshot fetch;
- "snapshot" records: only the first one aligned with that event was loaded live;
- after that, "depth" records are applied in order;
- an error ends the attempt live (gap, malformed message, off-grid price), so replay ignores
  records until the next "instrument" record.
"""

import argparse
import logging
from collections.abc import Iterable
from itertools import chain
from pathlib import Path
from typing import Any

from market_data_collector.binance import (
    MessageParseError,
    decode_json,
    parse_depth_update,
    parse_instrument,
    parse_snapshot,
)
from market_data_collector.config import DATA_DIR, SYMBOL, VENUE
from market_data_collector.events import BookSnapshot, DepthUpdate
from market_data_collector.instruments import Instrument, InstrumentError
from market_data_collector.orderbook import OrderBookGapError
from market_data_collector.session import BookSession, snapshot_is_aligned
from market_data_collector.storage import (
    ParquetArchive,
    raw_files,
    read_raw,
    snapshot_columns,
    update_columns,
)

logger = logging.getLogger(__name__)

# Errors that end an attempt live; in replay they mean "skip to the next attempt".
ATTEMPT_ENDING_ERRORS = (MessageParseError, InstrumentError, OrderBookGapError)


class ParquetSink:
    """BookSink that writes rows straight to a ParquetArchive (no thread: replay is offline)."""

    def __init__(self, archive: ParquetArchive, venue: str) -> None:
        self._archive = archive
        self._venue = venue

    def snapshot(self, snapshot: BookSnapshot, instrument: Instrument) -> None:
        columns = snapshot_columns(snapshot, instrument, self._venue)
        self._archive.write(columns, snapshot.recv_ts_ns)

    def update(self, event: DepthUpdate, instrument: Instrument) -> None:
        self._archive.write(update_columns(event, instrument, self._venue), event.recv_ts_ns)


def replay_records(records: Iterable[dict[str, Any]], symbol: str, sink: ParquetSink) -> int:
    """
    Drive BookSessions from raw records exactly as the live consumer did. Return the number
    of records read. CrossedBookError propagates: it stopped the live process too.
    """
    instrument: Instrument | None = None
    session: BookSession | None = None
    first_event: DepthUpdate | None = None
    attempt_alive = False
    n_records = 0

    for record in records:
        n_records += 1
        kind = record["kind"]
        if kind == "instrument":
            instrument = parse_instrument(decode_json(record["data"]), symbol)
            session, first_event, attempt_alive = None, None, True
            continue
        if not attempt_alive or instrument is None:
            continue
        try:
            if kind == "depth":
                payload = decode_json(record["data"])
                event = parse_depth_update(
                    payload, instrument, record["recv_ts_ns"], record["recv_mono_ns"]
                )
                if session is None:
                    first_event = event  # live: this event triggered the snapshot fetch
                else:
                    session.apply(event)
            elif kind == "snapshot":
                payload = decode_json(record["data"])
                snapshot = parse_snapshot(payload, instrument, record["recv_ts_ns"])
                if (
                    session is None
                    and first_event is not None
                    and snapshot_is_aligned(snapshot, first_event.first_update_id)
                ):
                    session = BookSession(instrument, sink)
                    session.load_snapshot(snapshot)
                    session.apply(first_event)
        except ATTEMPT_ENDING_ERRORS as e:
            logger.info(f"Attempt ended at a {kind} record ({type(e).__name__}: {e})")
            attempt_alive = False
    return n_records


def replay_archive(
    root: Path, out_root: Path, venue: str, symbol: str, run_id: str = "replay"
) -> int:
    """
    Replay every raw file of venue/symbol under root (in time order, .part files included)
    into hourly parquet under out_root. Return the number of records read.
    """
    files = raw_files(root, venue, symbol)
    archive = ParquetArchive(out_root, venue, symbol, run_id)
    try:
        records = chain.from_iterable(read_raw(path) for path in files)
        n_records = replay_records(records, symbol, ParquetSink(archive, venue))
    finally:
        archive.close()
    logger.info(f"Replayed {n_records} records from {len(files)} raw files into {out_root}")
    return n_records


def cli() -> None:
    """Console-script entry point (`uv run market-data-replay`)."""
    parser = argparse.ArgumentParser(description="Rebuild depth parquet from the raw archive.")
    parser.add_argument("root", type=Path, help=f"data root to read (live default: {DATA_DIR})")
    parser.add_argument("out_root", type=Path, help="where to write the replayed parquet")
    parser.add_argument("--venue", default=VENUE)
    parser.add_argument("--symbol", default=SYMBOL)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s | %(message)s")
    replay_archive(args.root, args.out_root, args.venue, args.symbol)
