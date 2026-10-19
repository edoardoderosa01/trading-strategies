"""
Collector entry point: supervisor loop plus the bootstrap/consume pipeline for one symbol.

Pipeline (one attempt, bootstrap_and_consume):
    reader task --(recv_ts_ns, recv_mono_ns, raw)--> bounded queue --> next_event (parse)
    --> DepthUpdate --> OrderBook.apply_update --> is_crossed check --> heartbeat log

Supervisor (main): every recoverable error ends the attempt; main waits with exponential
backoff plus jitter, then starts a fresh attempt (new connection, new snapshot). The backoff
resets once an attempt has gone live. CrossedBookError is a logic bug: log and exit non-zero.
"""

import asyncio
import logging
import random
import time
from typing import Any

from market_data_collector.binance import (
    MessageParseError,
    parse_depth_update,
    parse_instrument,
    parse_snapshot,
)
from market_data_collector.config import (
    LIMIT,
    SPEED,
    SYMBOL,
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
from market_data_collector.rest_client import (
    ExchangeInfoError,
    SnapshotError,
    get_exchange_info,
    get_snapshot,
)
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


async def next_message(
    queue: asyncio.Queue, reader_task: asyncio.Task
) -> tuple[int, int, dict[str, Any]]:
    """
    Return the next buffered (recv_ts_ns, recv_mono_ns, raw_message).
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
    queue: asyncio.Queue, reader_task: asyncio.Task, instrument: Instrument
) -> DepthUpdate:
    """
    Return the next buffered message, translated into a DepthUpdate.
    """
    recv_ts_ns, recv_mono_ns, raw = await next_message(queue, reader_task)
    return parse_depth_update(raw, instrument, recv_ts_ns, recv_mono_ns)


async def fetch_aligned_snapshot(instrument: Instrument, first_update_id: int) -> BookSnapshot:
    """
    Fetch a REST snapshot that is not older than the first buffered event.
    Only the snapshot is re-fetched; the WebSocket keeps buffering meanwhile.
    """
    for attempt in range(1, SNAPSHOT_MAX_TRIES + 1):
        raw = await asyncio.to_thread(get_snapshot, instrument.symbol, LIMIT)
        snapshot = parse_snapshot(raw, instrument, recv_ts_ns=time.time_ns())
        if snapshot.last_update_id >= first_update_id:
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
) -> None:
    """
    One attempt: connect, buffer, align a snapshot, then apply events until an error.
    Sets `live` once the first event is applied (the supervisor uses it to reset backoff).
    n_events stops it early (tests only).
    """
    queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
    # The reader starts first, so events are buffered while instrument and snapshot load.
    reader_task = asyncio.create_task(connect_to_websocket(build_ws_url(symbol, speed), queue))

    try:
        exchange_info = await asyncio.to_thread(get_exchange_info)
        instrument = parse_instrument(exchange_info, symbol)
        logger.info(
            f"Instrument {instrument.symbol}: "
            f"tick_size={instrument.tick_size}, step_size={instrument.step_size}"
        )
        event = await next_event(queue, reader_task, instrument)
        snapshot = await fetch_aligned_snapshot(instrument, event.first_update_id)
        logger.info(f"Snapshot fetched, lastUpdateId={snapshot.last_update_id}")

        book = OrderBook()
        book.load_snapshot(snapshot)
        processed = 0
        next_heartbeat_ns = 0  # first heartbeat on the first applied event

        while True:
            if book.apply_update(event):
                if book.is_crossed():
                    raise CrossedBookError(
                        f"best bid {book.best_bid()} >= best ask {book.best_ask()} "
                        f"after update u={event.final_update_id}"
                    )
                if processed == 0 and live is not None:
                    live.set()
                processed += 1
                if event.recv_mono_ns >= next_heartbeat_ns:
                    logger.info(heartbeat_line(book, instrument, event, processed))
                    next_heartbeat_ns = event.recv_mono_ns + HEARTBEAT_EVERY_NS
                if n_events is not None and processed >= n_events:
                    return
            event = await next_event(queue, reader_task, instrument)
    finally:
        reader_task.cancel()
        try:
            await reader_task
        except asyncio.CancelledError:
            pass
        except Exception as e:  # noqa: BLE001 - the attempt's own error is already propagating
            logger.debug(f"Reader task ended with {e!r}")


async def main(symbol: str = SYMBOL, speed: int = SPEED, n_events: int | None = None) -> None:
    """
    Supervisor: run attempts forever, retrying recoverable errors with backoff and jitter.
    """
    attempts = 0  # consecutive attempts that never went live
    while True:
        live = asyncio.Event()
        try:
            await bootstrap_and_consume(symbol, speed, n_events, live=live)
        except CrossedBookError as e:
            logger.critical(f"{type(e).__name__}: {e}, logic error, stopping")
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
    Console-script entry point (`uv run market-data-collector`).
    """
    setup_logging()
    asyncio.run(main())


if __name__ == "__main__":
    run()
