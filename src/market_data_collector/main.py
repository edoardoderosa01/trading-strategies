"""
Collector entry point: supervisor loop plus the bootstrap/consume pipeline for one symbol.

Pipeline (one attempt, bootstrap_and_consume):
    reader task --(recv_ts_ns, recv_mono_ns, text)--> bounded queue --> next_event
    next_event: archive the raw text, then parse it into a DepthUpdate
    BookSession: apply to the book, crossed check, record the applied event --> heartbeat log
    Recorder: hands raw records and applied events to a writer thread (raw archive + parquet)

Supervisor (main): every recoverable error ends the attempt; main waits with exponential
backoff plus jitter, then starts a fresh attempt (new connection, new snapshot). The backoff
resets once an attempt has gone live. CrossedBookError (a logic bug) and WriterError (data
would be lost) are fatal: log and exit non-zero. SIGTERM/SIGINT stop it cleanly: the recorder
drains its queue and publishes every open file before the process exits.
"""

import asyncio
import logging
import random
import signal
import time
from pathlib import Path

from market_data_collector.binance import (
    MessageParseError,
    decode_json,
    instrument_payload,
    parse_depth_update,
    parse_instrument,
    parse_snapshot,
)
from market_data_collector.config import (
    DATA_DIR,
    LIMIT,
    SPEED,
    SYMBOL,
    VENUE,
    build_ws_url,
    setup_logging,
)
from market_data_collector.events import BookSnapshot, DepthUpdate
from market_data_collector.instruments import Instrument, InstrumentError
from market_data_collector.orderbook import (
    CrossedBookError,
    OrderBook,
    OrderBookError,
)
from market_data_collector.recorder import NullRecorder, Recorder, WriterError
from market_data_collector.rest_client import (
    ExchangeInfoError,
    SnapshotError,
    get_exchange_info,
    get_snapshot,
)
from market_data_collector.session import BookSession, snapshot_is_aligned
from market_data_collector.websocket_client import (
    StreamClosedError,
    StreamError,
    StreamStaleError,
    connect_to_websocket,
)

logger = logging.getLogger(__name__)

QUEUE_TIMEOUT = 10  # seconds without any message before the stream is considered stale
QUEUE_MAXSIZE = 1000  # buffered messages (~100 s at 10 msg/s) before QueueOverflowError
MAX_BACKOFF = 60  # seconds, cap of the exponential backoff between attempts
SNAPSHOT_MAX_TRIES = 3  # REST snapshots per attempt before giving up with SnapshotError
SNAPSHOT_RETRY_DELAY = 1  # seconds between snapshot fetches
HEARTBEAT_EVERY_NS = 60 * 1_000_000_000  # one status log line per minute while live

# Errors that end an attempt and are retried with backoff.
RETRYABLE_ERRORS = (
    StreamError,
    SnapshotError,
    ExchangeInfoError,
    InstrumentError,
    MessageParseError,
    OrderBookError,  # its subclass CrossedBookError is caught first and is fatal
)


async def next_message(queue: asyncio.Queue, reader_task: asyncio.Task) -> tuple[int, int, str]:
    """
    Return the next buffered (recv_ts_ns, recv_mono_ns, message_text).
    Waits for whichever happens first: a message, the reader ending, or QUEUE_TIMEOUT.
    Raise the reader's StreamError (e.g. QueueOverflowError), StreamClosedError if the reader
    ended otherwise, or StreamStaleError if the connection is open but silent.
    """
    if not queue.empty():
        return queue.get_nowait()  # buffered messages first, without suspending
    if not reader_task.done():
        getter = asyncio.create_task(queue.get())
        done, _ = await asyncio.wait(
            {getter, reader_task}, timeout=QUEUE_TIMEOUT, return_when=asyncio.FIRST_COMPLETED
        )
        if getter in done:
            return getter.result()
        getter.cancel()  # reader ended or timeout: stop waiting on the queue
    if reader_task.done():
        exc = reader_task.exception()
        if isinstance(exc, StreamError):
            raise exc
        raise StreamClosedError("WebSocket stream ended") from exc
    raise StreamStaleError(f"No data received for {QUEUE_TIMEOUT} seconds, stream is stale")


async def next_event(
    queue: asyncio.Queue,
    reader_task: asyncio.Task,
    instrument: Instrument,
    recorder: Recorder | NullRecorder,
) -> DepthUpdate:
    """
    Return the next buffered message, translated into a DepthUpdate. The text is archived
    before parsing, so a message that fails to parse is still in the raw archive.
    """
    recv_ts_ns, recv_mono_ns, text = await next_message(queue, reader_task)
    recorder.raw("depth", recv_ts_ns, recv_mono_ns, text)
    return parse_depth_update(decode_json(text), instrument, recv_ts_ns, recv_mono_ns)


async def fetch_aligned_snapshot(
    instrument: Instrument, first_update_id: int, recorder: Recorder | NullRecorder
) -> BookSnapshot:
    """
    Fetch a REST snapshot that is not older than the first buffered event.
    Only the snapshot is re-fetched; the WebSocket keeps buffering meanwhile.
    Every fetched snapshot is archived, aligned or not, so replay sees what the live run saw.
    """
    for attempt in range(1, SNAPSHOT_MAX_TRIES + 1):
        raw = await asyncio.to_thread(get_snapshot, instrument.symbol, LIMIT)
        recv_ts_ns = time.time_ns()
        recorder.raw_json("snapshot", recv_ts_ns, raw)
        snapshot = parse_snapshot(raw, instrument, recv_ts_ns)
        if snapshot_is_aligned(snapshot, first_update_id):
            return snapshot
        logger.info(
            f"Snapshot {snapshot.last_update_id} older than first event "
            f"U={first_update_id}, re-fetching ({attempt}/{SNAPSHOT_MAX_TRIES})"
        )
        await asyncio.sleep(SNAPSHOT_RETRY_DELAY)
    raise SnapshotError(
        f"Snapshot still older than first event U={first_update_id} "
        f"after {SNAPSHOT_MAX_TRIES} tries"
    )


def heartbeat_line(
    book: OrderBook, instrument: Instrument, event: DepthUpdate, processed: int
) -> str:
    """
    One-line status of a live book: top of book in exchange units, depth, and the
    receive-minus-exchange time of the last event (includes local clock offset, so it is a
    diagnostic, not a latency measurement, until the clock is disciplined in slice 8).
    """
    bid, ask = book.best_bid(), book.best_ask()
    if bid is None or ask is None:
        top = "one side empty"
    else:
        top = (
            f"bid {instrument.from_ticks(bid[0])} x {instrument.from_steps(bid[1])}, "
            f"ask {instrument.from_ticks(ask[0])} x {instrument.from_steps(ask[1])}, "
            f"spread {ask[0] - bid[0]} ticks"
        )
    recv_minus_exch_ms = event.recv_ts_ns // 1_000_000 - event.exch_event_ts_ms
    return (
        f"{instrument.symbol} live: {processed} events, {top}, "
        f"levels {len(book.bids)}/{len(book.asks)}, recv-exch {recv_minus_exch_ms} ms"
    )


async def bootstrap_and_consume(
    symbol: str = SYMBOL,
    speed: int = SPEED,
    n_events: int | None = None,
    live: asyncio.Event | None = None,
    recorder: Recorder | NullRecorder | None = None,
) -> None:
    """
    One attempt: connect, buffer, align a snapshot, then apply events until an error.
    Sets 'live' once the first event is applied (the supervisor uses it to reset backoff).
    Without a recorder nothing is persisted. n_events stops it early (tests only).
    """
    recorder = recorder or NullRecorder()
    queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
    # The reader starts first, so events are buffered while instrument and snapshot load.
    reader_task = asyncio.create_task(connect_to_websocket(build_ws_url(symbol, speed), queue))

    try:
        exchange_info = await asyncio.to_thread(get_exchange_info)
        payload = instrument_payload(exchange_info, symbol)
        # The instrument record marks the start of an attempt in the raw archive.
        recorder.raw_json("instrument", time.time_ns(), payload)
        instrument = parse_instrument(payload, symbol)
        logger.info(
            f"Instrument {instrument.symbol}: "
            f"tick_size={instrument.tick_size}, step_size={instrument.step_size}"
        )
        event = await next_event(queue, reader_task, instrument, recorder)
        snapshot = await fetch_aligned_snapshot(instrument, event.first_update_id, recorder)
        logger.info(f"Snapshot fetched, lastUpdateId={snapshot.last_update_id}")

        session = BookSession(instrument, recorder)
        session.load_snapshot(snapshot)
        next_heartbeat_ns = 0  # first heartbeat on the first applied event

        while True:
            if session.apply(event):
                if session.applied == 1 and live is not None:
                    live.set()
                if event.recv_mono_ns >= next_heartbeat_ns:
                    logger.info(heartbeat_line(session.book, instrument, event, session.applied))
                    next_heartbeat_ns = event.recv_mono_ns + HEARTBEAT_EVERY_NS
                if n_events is not None and session.applied >= n_events:
                    return
            event = await next_event(queue, reader_task, instrument, recorder)
    finally:
        reader_task.cancel()
        try:
            await reader_task
        except asyncio.CancelledError:
            pass
        except Exception as e:  # noqa: BLE001 - the attempt's own error is already propagating
            logger.debug(f"Reader task ended with {e!r}")


async def main(
    symbol: str = SYMBOL,
    speed: int = SPEED,
    n_events: int | None = None,
    data_dir: Path | None = None,
) -> None:
    """
    Supervisor: run attempts forever, retrying recoverable errors with backoff and jitter.
    Persists everything under data_dir (default DATA_DIR) through one Recorder per process.
    """
    data_dir = data_dir or DATA_DIR
    main_task = asyncio.current_task()
    if main_task is not None:
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, main_task.cancel)

    with Recorder(data_dir, VENUE, symbol) as recorder:
        logger.info(f"Recording to {data_dir} (run {recorder.run_id})")
        attempts = 0  # consecutive attempts that never went live
        while True:
            live = asyncio.Event()
            try:
                await bootstrap_and_consume(symbol, speed, n_events, live=live, recorder=recorder)
            except (CrossedBookError, WriterError) as e:
                logger.critical(f"{type(e).__name__}: {e}, stopping")
                raise
            except RETRYABLE_ERRORS as e:
                if live.is_set():
                    attempts = 0
                attempts += 1
                # Jitter (x0.5-1.5) spreads reconnects so many clients don't retry in lockstep.
                backoff = min(2**attempts, MAX_BACKOFF) * random.uniform(0.5, 1.5)
                logger.warning(
                    f"{type(e).__name__}: {e} (cause: {e.__cause__!r}), retrying in {backoff:.1f}s"
                )
                await asyncio.sleep(backoff)


def run() -> None:
    """
    Console-script entry point.
    A stop signal is a normal shutdown (exit code 0); fatal errors still exit non-zero.
    """
    setup_logging()
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("Stopped by signal, files closed")


if __name__ == "__main__":
    run()
