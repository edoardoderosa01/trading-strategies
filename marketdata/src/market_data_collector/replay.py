"""
Rebuild the parquet tables from the raw archive.

    uv run market-data-replay data OUT --venue binance_usdm --date 2026-12-23 --check

The raw archive is the source of truth; parquet is derived from it. If a parser bug is found
later, or the collector was killed before an hour's parquet was finished, replay regenerates
the tables from raw. It runs the venue's core (core.py) on the archived records, in the
same order as live, so it makes the same decisions: the REST requests the core returns are
simply ignored, because their responses are already in the archive.

The unit of replay is a run (one collector process): a core is created at its "start" record.
To rebuild one day, each run that recorded on that day is replayed from its start, and only
the day's rows are written. The planned daily restart at 23:50 UTC (deploy/) keeps that
lead-in to ten minutes. Rebuilt files get the same names as the live ones, so --check can
compare them one by one.

Time: O(records of the runs replayed). Memory: the state of the books plus one row group per
open table, independent of the length of the day.

Known limit: a REST check received just before midnight and compared just after it belongs to
the previous day, and a one-day replay of that day misses its row (whole-archive replay does not).
"""

import argparse
import json
import logging
import sys
from collections.abc import Iterable
from datetime import UTC, date, datetime
from itertools import chain
from pathlib import Path

import pyarrow.parquet as pq

from market_data_collector.config import DATA_DIR
from market_data_collector.core import Record, Sink, VenueCore
from market_data_collector.orderbook import CrossedBookError
from market_data_collector.parsing import MessageParseError
from market_data_collector.storage import (
    PARQUET_ROW_GROUP_ROWS,
    Tables,
    file_date,
    raw_runs,
    read_raw,
)
from market_data_collector.venues import ADAPTERS

logger = logging.getLogger(__name__)

# Errors that ended a connection attempt live. The live runner archived a "disconnect"
# record right after, which takes the books down in replay as well.
CONNECTION_ERRORS = (MessageParseError,)


def replay_records(records: Iterable[Record], venue: str, sink: Sink) -> int:
    """
    Drive the venue's core from raw records exactly as the live runner did. Return the
    number of records read. A crossed book stopped the live process, whose last record is the
    "disconnect" it archived on the way out: records are skipped until then.
    """
    adapter = ADAPTERS[venue]
    core: VenueCore | None = None
    crossed = False
    n_records = 0
    for record in records:
        n_records += 1
        if record["kind"] == "start":
            core = adapter.new_core(json.loads(record["data"])["symbols"], sink)
        if core is None:
            continue
        if record["kind"] in ("start", "disconnect"):
            crossed = False
        if crossed:
            continue
        try:
            core.on_record(record)
        except CONNECTION_ERRORS as e:
            logger.info(f"Connection ended at a {record['kind']} record ({type(e).__name__}: {e})")
        except CrossedBookError as e:
            logger.error(f"Crossed book, skipping to the next disconnect: {e}")
            crossed = True
    if core is None and n_records:
        logger.warning(f"{n_records} records skipped: this run's 'start' record is missing")
    return n_records


def replay_archive(root: Path, out_root: Path, venue: str, day: date | None = None) -> int:
    """
    Replay a venue's raw files under root (.part files included) into hourly parquet under
    out_root: every run, or only what was received on one UTC day. Return the records read.
    """
    if out_root.resolve() == root.resolve():
        raise ValueError("replay must write to another folder: here it would overwrite live tables")
    n_records = n_files = 0
    first_hour = None
    if day is not None:
        first_hour = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) // 3_600
    for run_id, files in raw_runs(root, venue).items():
        if day is not None:
            if all(file_date(path) != day for path in files):
                continue
            files = [path for path in files if file_date(path) <= day]
        tables = Tables(out_root, venue, run_id, first_hour)
        try:
            records = chain.from_iterable(read_raw(path) for path in files)
            n_records += replay_records(records, venue, tables)
        finally:
            tables.close()
        n_files += len(files)
    logger.info(f"Replayed {n_records} records from {n_files} raw files into {out_root}")
    return n_records


def _table_files(root: Path, venue: str, day: date | None) -> set[Path]:
    base = root / "parquet"
    date_dir = "date=*" if day is None else f"date={day.isoformat()}"
    return {
        path.relative_to(base) for path in base.glob(f"*/venue={venue}/**/{date_dir}/*.parquet")
    }


def _same_rows(left: Path, right: Path) -> bool:
    """Same schema, rows and order, compared one row group at a time (hours can be large)."""
    with pq.ParquetFile(left) as a, pq.ParquetFile(right) as b:
        if a.schema_arrow != b.schema_arrow or a.metadata.num_rows != b.metadata.num_rows:
            return False
        batches = zip(
            a.iter_batches(PARQUET_ROW_GROUP_ROWS),
            b.iter_batches(PARQUET_ROW_GROUP_ROWS),
            strict=True,
        )
        return all(x.equals(y) for x, y in batches)


def compare_tables(
    live_root: Path, replayed_root: Path, venue: str, day: date | None = None
) -> list[str]:
    """
    Problems found comparing live tables with replayed ones, empty if identical. A file that
    only replay has is not a problem: a killed process leaves its last hour unfinished, and
    rebuilding it is what replay is for.
    """
    live, replayed = (_table_files(root, venue, day) for root in (live_root, replayed_root))
    if not replayed:
        return ["nothing was rebuilt: no raw data for this selection"]
    for path in sorted(replayed - live):
        logger.info(f"Rebuilt, missing live: {path}")
    problems = [f"live file not rebuilt: {path}" for path in sorted(live - replayed)]
    for path in sorted(live & replayed):
        if not _same_rows(live_root / "parquet" / path, replayed_root / "parquet" / path):
            problems.append(f"rows differ: {path}")
    logger.info(f"Compared {len(live & replayed)} files: {len(problems)} problems")
    return problems


def cli(argv: list[str] | None = None) -> None:
    """Console-script entry point (`uv run market-data-replay`)."""
    parser = argparse.ArgumentParser(description="Rebuild parquet tables from the raw archive.")
    parser.add_argument("root", type=Path, help=f"data root to read (live default: {DATA_DIR})")
    parser.add_argument("out_root", type=Path, help="where to write the replayed parquet")
    parser.add_argument("--venue", choices=sorted(ADAPTERS), default="binance_usdm")
    parser.add_argument("--date", type=date.fromisoformat, help="only this UTC day (default: all)")
    parser.add_argument(
        "--check", action="store_true", help="compare with the live tables; exit 1 if they differ"
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s | %(message)s")
    replay_archive(args.root, args.out_root, args.venue, args.date)
    if args.check:
        problems = compare_tables(args.root, args.out_root, args.venue, args.date)
        for problem in problems:
            logger.error(problem)
        sys.exit(1 if problems else 0)
