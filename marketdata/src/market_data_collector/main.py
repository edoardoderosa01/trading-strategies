"""
Collector entry point: the live runner and its supervisor, for one venue per process.

    uv run market-data-collector --venue binance_usdm --symbols BTCUSDT,ETHUSDT

Pipeline (venue-neutral; the venue specifics live behind venues.VenueAdapter):

    reader task per connection --"ws" records--> bounded asyncio.Queue --> consumer loop
    REST fetch tasks ----"instrument"/"snapshot"/"check" records--^
    consumer loop, per record: archive it (Recorder.raw), then core.on_record(record)
        -> the core writes tables through the Recorder and returns REST Requests
        -> each Request becomes a fetch task, whose response re-enters the queue as a record

REST responses travel through the same queue as WebSocket messages, so the archive holds
the exact interleaving the core saw, and replay reproduces every decision.

Supervisor (main): connection-level errors (closed, stale, overflow, unroutable message)
end the connection attempt: a "disconnect" record takes every book down, then it reconnects
with exponential backoff plus jitter (reset when a book had gone live). Book-level problems
(gaps, malformed messages) are handled inside the core without reconnecting.
CrossedBookError (a bug) and WriterError (data would be lost) are fatal: log, exit non-zero.
SIGTERM/SIGINT stop it cleanly: the recorder drains its queue and publishes every file.
"""

import argparse
import asyncio
import logging
import random
import signal
import time
from dataclasses import dataclass
from pathlib import Path

from market_data_collector.config import DATA_DIR, setup_logging
from market_data_collector.core import Record, Request, VenueCore, compact_json, make_record
from market_data_collector.instruments import InstrumentError
from market_data_collector.metrics import Heartbeat
from market_data_collector.orderbook import CrossedBookError
from market_data_collector.parsing import MessageParseError
from market_data_collector.recorder import NullRecorder, Recorder, WriterError
from market_data_collector.rest_client import RestError
from market_data_collector.storage import unfinished_files
from market_data_collector.venues import ADAPTERS, VenueAdapter
from market_data_collector.websocket_client import (
    StreamClosedError,
    StreamError,
    read_connection,
)

logger = logging.getLogger(__name__)

QUEUE_MAXSIZE = 50_000  # buffered records (~35 s at Binance's busiest ~1,500 msg/s)
STALE_AFTER_S = 10  # seconds without any message on a connection before it is stale
MAX_BACKOFF = 60  # seconds, cap of the exponential backoff
SNAPSHOT_RETRY_DELAY = 1  # seconds before re-fetching a snapshot that was too old
HEARTBEAT_EVERY_S = 60  # one metrics block per minute
CHECK_EVERY_S = 300  # mean interval between REST-consistency checks (jittered)

# Errors that end a connection attempt and are retried with backoff.
RETRYABLE_ERRORS = (StreamError, MessageParseError)
# Errors that stop the process.
FATAL_ERRORS = (CrossedBookError, WriterError)

Sink = Recorder | NullRecorder


def backoff_delay(failures: int) -> float:
    """Exponential backoff, capped, with x0.5-1.5 jitter so clients don't retry in lockstep."""
    return float(min(2**failures, MAX_BACKOFF)) * random.uniform(0.5, 1.5)


def handle(record: Record, core: VenueCore, recorder: Sink) -> list[Request]:
    """Archive one record, then let the core decide from it. The order is the invariant."""
    recorder.raw(record)
    return core.on_record(record)


class Fetcher:
    """
    Runs a core's REST Requests as background tasks (blocking calls via to_thread). Each
    response is put into the consumer queue as a record, so it is archived and handled in
    order with the WebSocket messages. A failed call is retried with backoff until it
    succeeds or the connection attempt ends (cancel_all).
    """

    def __init__(self, adapter: VenueAdapter, queue: asyncio.Queue[Record]) -> None:
        self._adapter = adapter
        self._queue = queue
        self._tasks: set[asyncio.Task[None]] = set()

    def submit(self, requests: list[Request]) -> None:
        for request in requests:
            task = asyncio.create_task(self._run(request))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _run(self, request: Request) -> None:
        if request.failures:
            delay = backoff_delay(request.failures)
            logger.info(f"{request.symbol}: resync in {delay:.1f} s")
        else:
            delay = SNAPSHOT_RETRY_DELAY if request.retry else 0.0
        attempt = 0
        while True:
            if delay:
                await asyncio.sleep(delay)
            try:
                payload = await asyncio.to_thread(self._adapter.fetch, request)
                break
            except (RestError, InstrumentError) as e:
                attempt += 1
                delay = backoff_delay(attempt)
                logger.warning(
                    f"{request.kind} {request.symbol} failed ({e}), retry in {delay:.1f} s"
                )
        record = make_record(
            request.kind,
            time.time_ns(),
            None,
            compact_json(payload),
            symbol=request.symbol,
            epoch=request.epoch,
        )
        try:
            self._queue.put_nowait(record)
        except asyncio.QueueFull:
            # The readers will hit the same full queue and end the attempt.
            logger.warning(f"queue full, {request.kind} response for {request.symbol} dropped")

    async def cancel_all(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)


async def next_record(queue: asyncio.Queue[Record], readers: set[asyncio.Task[None]]) -> Record:
    """
    Return the next queued record, waiting for whichever happens first: a record, or a
    reader ending. Raise the reader's StreamError (stale, overflow), or StreamClosedError
    if it ended otherwise.
    """
    if not queue.empty():
        return queue.get_nowait()  # buffered records first, without suspending
    getter = asyncio.create_task(queue.get())
    done, _ = await asyncio.wait({getter, *readers}, return_when=asyncio.FIRST_COMPLETED)
    if getter in done:
        return getter.result()
    getter.cancel()  # a reader ended: stop waiting on the queue
    for reader in readers:
        if reader.done():
            exc = None if reader.cancelled() else reader.exception()
            if isinstance(exc, StreamError):
                raise exc
            raise StreamClosedError(f"WebSocket {reader.get_name()} ended") from exc
    raise AssertionError("unreachable: asyncio.wait returned nothing done")


@dataclass(frozen=True, slots=True)
class RunOptions:
    """What one venue process collects, and how."""

    symbols: list[str]
    kinds: list[str]
    data_dir: Path
    check_every_s: float = CHECK_EVERY_S
    n_records: int | None = None  # stop after this many records (tests only)


async def heartbeat_loop(
    heartbeat: Heartbeat, queue: asyncio.Queue[Record], recorder: Sink
) -> None:
    """Log the metrics block every HEARTBEAT_EVERY_S, beside the consumer loop."""
    while True:
        await asyncio.sleep(HEARTBEAT_EVERY_S)
        for line in await heartbeat.lines(queue.qsize(), recorder.queue_size()):
            logger.info(line)


async def check_loop(core: VenueCore, fetcher: Fetcher, every_s: float) -> None:
    """Request REST-consistency checks at jittered intervals (mean every_s)."""
    while True:
        await asyncio.sleep(every_s * random.uniform(0.5, 1.5))
        fetcher.submit(core.check_requests())


async def run_connections(
    adapter: VenueAdapter, core: VenueCore, recorder: Sink, options: RunOptions
) -> None:
    """One connection attempt: open every connection, then consume records until an error."""
    queue: asyncio.Queue[Record] = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
    fetcher = Fetcher(adapter, queue)
    connections = adapter.connections(options.symbols, options.kinds)
    urls = compact_json({c.name: c.url for c in connections})
    fetcher.submit(handle(make_record("connect", time.time_ns(), None, urls), core, recorder))
    readers = {
        asyncio.create_task(
            read_connection(
                c.name, c.url, queue, c.subscribe, c.keepalive, stale_after_s=STALE_AFTER_S
            ),
            name=c.name,
        )
        for c in connections
    }
    timers = [
        asyncio.create_task(heartbeat_loop(Heartbeat(core, options.data_dir), queue, recorder)),
        asyncio.create_task(check_loop(core, fetcher, options.check_every_s)),
    ]
    handled = 0
    try:
        while options.n_records is None or handled < options.n_records:
            record = await next_record(queue, readers)
            fetcher.submit(handle(record, core, recorder))
            handled += 1
    finally:
        for task in [*readers, *timers]:
            task.cancel()
        await asyncio.gather(*readers, *timers, return_exceptions=True)
        await fetcher.cancel_all()


async def main(
    venue: str = "binance_usdm",
    symbols: list[str] | None = None,
    kinds: list[str] | None = None,
    data_dir: Path | None = None,
    n_records: int | None = None,
    check_every_s: float = CHECK_EVERY_S,
) -> None:
    """
    Supervisor: run connection attempts forever, retrying recoverable errors with backoff.
    Persists everything under data_dir (default DATA_DIR) through one Recorder per process.
    """
    adapter = ADAPTERS[venue]
    options = RunOptions(
        symbols=symbols or list(adapter.default_symbols),
        kinds=kinds or list(adapter.stream_kinds),
        data_dir=data_dir or DATA_DIR,
        check_every_s=check_every_s,
        n_records=n_records,
    )
    main_task = asyncio.current_task()
    if main_task is not None:
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, main_task.cancel)

    leftovers = unfinished_files(options.data_dir)
    if leftovers:
        logger.warning(
            f"{len(leftovers)} unfinished files from a killed run (e.g. {leftovers[0]}): raw "
            f".part files are readable; rebuild parquet with market-data-replay"
        )
    with Recorder(options.data_dir, venue) as recorder:
        logger.info(
            f"{venue} {options.symbols} {options.kinds}: recording to {options.data_dir} "
            f"(run {recorder.run_id})"
        )
        core = adapter.new_core(options.symbols, recorder)
        start = {
            "venue": venue,
            "symbols": options.symbols,
            "streams": options.kinds,
            "run_id": recorder.run_id,
        }
        handle(make_record("start", time.time_ns(), None, compact_json(start)), core, recorder)

        def disconnect(reason: str) -> None:
            handle(make_record("disconnect", time.time_ns(), None, reason), core, recorder)

        failures = 0  # consecutive connection attempts without a live book
        while True:
            try:
                await run_connections(adapter, core, recorder, options)
                disconnect("stopped")
                return
            except asyncio.CancelledError:
                disconnect("shutdown")
                raise
            except FATAL_ERRORS as e:
                logger.critical(f"{type(e).__name__}: {e}, stopping")
                if not isinstance(e, WriterError):
                    disconnect(f"fatal {type(e).__name__}")
                raise
            except RETRYABLE_ERRORS as e:
                if core.live_books():
                    failures = 0
                failures += 1
                disconnect(f"{type(e).__name__}: {e}")
                backoff = backoff_delay(failures)
                logger.warning(
                    f"{type(e).__name__}: {e} (cause: {e.__cause__!r}), reconnecting in "
                    f"{backoff:.1f}s"
                )
                await asyncio.sleep(backoff)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Collect L2 books, trades and funding.")
    parser.add_argument("--venue", choices=sorted(ADAPTERS), default="binance_usdm")
    parser.add_argument(
        "--symbols", help="comma-separated, venue-native (default: BTC, ETH, SOL, HYPE)"
    )
    parser.add_argument("--streams", help="comma-separated subset of depth,bbo,trades,funding")
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR)
    parser.add_argument(
        "--check-every", type=float, default=CHECK_EVERY_S, help="mean seconds between REST checks"
    )
    return parser.parse_args(argv)


def run() -> None:
    """
    Console-script entry point.
    A stop signal is a normal shutdown (exit code 0); fatal errors still exit non-zero.
    """
    args = parse_args()
    setup_logging(Path("logs") / f"collector-{args.venue}.log")
    symbols = args.symbols.split(",") if args.symbols else None
    kinds = args.streams.split(",") if args.streams else None
    try:
        asyncio.run(main(args.venue, symbols, kinds, args.data_dir, None, args.check_every))
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("Stopped by signal, files closed")


if __name__ == "__main__":
    run()
