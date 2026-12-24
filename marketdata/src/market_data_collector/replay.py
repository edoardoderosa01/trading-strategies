"""
Rebuild the parquet tables from the raw archive.

    uv run market-data-replay data/ replayed/ --venue binance_usdm

The raw archive is the source of truth; parquet is derived from it. If a parser bug is found
later, or the collector was killed before an hour's parquet was finished, replay regenerates
the tables from raw. It runs the venue's core (core.py) on the archived records, in the
same order as live, so it makes the same decisions: the REST requests the core returns are
simply ignored, because their responses are already in the archive.

Replay processes whole runs: a core is created at each "start" record (process start), and
records before the first "start" (a partial archive) are skipped.
"""

import argparse
import json
import logging
from collections.abc import Iterable
from itertools import chain
from pathlib import Path

from market_data_collector.config import DATA_DIR
from market_data_collector.core import Record, Sink, VenueCore
from market_data_collector.parsing import MessageParseError
from market_data_collector.storage import Tables, raw_files, read_raw
from market_data_collector.venues import ADAPTERS

logger = logging.getLogger(__name__)

# Errors that ended a connection attempt live. The live runner archived a "disconnect"
# record right after, which takes the books down in replay as well.
CONNECTION_ERRORS = (MessageParseError,)


def replay_records(records: Iterable[Record], venue: str, sink: Sink) -> int:
    """
    Drive the venue's core from raw records exactly as the live runner did. Return the
    number of records read. CrossedBookError propagates: it stopped the live process too.
    """
    adapter = ADAPTERS[venue]
    core: VenueCore | None = None
    n_records = 0
    for record in records:
        n_records += 1
        if record["kind"] == "start":
            core = adapter.new_core(json.loads(record["data"])["symbols"], sink)
        if core is None:
            continue
        try:
            core.on_record(record)
        except CONNECTION_ERRORS as e:
            logger.info(f"Connection ended at a {record['kind']} record ({type(e).__name__}: {e})")
    return n_records


def replay_archive(root: Path, out_root: Path, venue: str, run_id: str = "replay") -> int:
    """
    Replay every raw file of a venue under root (in time order, .part files included) into
    hourly parquet under out_root. Return the number of records read.
    """
    files = raw_files(root, venue)
    tables = Tables(out_root, venue, run_id)
    try:
        records = chain.from_iterable(read_raw(path) for path in files)
        n_records = replay_records(records, venue, tables)
    finally:
        tables.close()
    logger.info(f"Replayed {n_records} records from {len(files)} raw files into {out_root}")
    return n_records


def cli() -> None:
    """Console-script entry point (`uv run market-data-replay`)."""
    parser = argparse.ArgumentParser(description="Rebuild parquet tables from the raw archive.")
    parser.add_argument("root", type=Path, help=f"data root to read (live default: {DATA_DIR})")
    parser.add_argument("out_root", type=Path, help="where to write the replayed parquet")
    parser.add_argument("--venue", choices=sorted(ADAPTERS), default="binance_usdm")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s | %(message)s")
    replay_archive(args.root, args.out_root, args.venue)
