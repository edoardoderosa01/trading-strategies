"""
WebSocket reader task: receive, timestamp, enqueue. Nothing else.

It stays minimal so that receive timestamps are taken as close to arrival as possible and
so that it never waits on the consumer. It does not even decode JSON: the consumer archives
the text exactly as received, then parses it.

Liveness:
- the websockets library answers server pings automatically and sends its own;
- stale_after_s without any message raises StreamStaleError (a silent connection);
- keepalive: an application-level message sent periodically, for venues that close
  connections they have not heard from (Hyperliquid: {"method": "ping"} at least every
  60 s). Binance closes connections after 24 h; that surfaces as the reader ending.
"""

import asyncio
import time

import websockets

from market_data_collector.core import make_record

# Max wait for the server's reply when closing. Until the close ends, no "disconnect" record is
# written and the book still counts as live without receiving anything. Binance does not reply:
# the library's default of 10 s was wasted at every reconnect (measured 2026-12-24).
CLOSE_TIMEOUT_S = 1.0


class StreamError(Exception):
    """WebSocket stream stopped delivering data, resync needed"""


class StreamClosedError(StreamError):
    """Reader task ended (connection closed or failed)"""


class StreamStaleError(StreamError):
    """Connection open but no data received for too long"""


class QueueOverflowError(StreamError):
    """Queue full, consumer too slow: messages would be dropped, so the book is unusable"""


async def read_connection(
    name: str,
    url: str,
    queue: asyncio.Queue,  # type: ignore[type-arg]
    subscribe: tuple[str, ...] = (),
    keepalive: str | None = None,
    keepalive_every_s: float = 30.0,
    stale_after_s: float = 10.0,
) -> None:
    """
    Connect, send the subscription messages, then read forever and put one "ws" record per
    message into the queue: {"kind": "ws", "recv_ts_ns", "recv_mono_ns", "conn": name,
    "data": text}. Never blocks on a full queue: dropping a message would silently corrupt
    a book, so it raises QueueOverflowError and the runner reconnects.
    """
    async with websockets.connect(url, close_timeout=CLOSE_TIMEOUT_S) as ws:
        for message in subscribe:
            await ws.send(message)
        last_message = next_keepalive = time.monotonic()
        next_keepalive += keepalive_every_s
        while True:
            now = time.monotonic()
            if keepalive is not None and now >= next_keepalive:
                await ws.send(keepalive)
                next_keepalive = now + keepalive_every_s
            deadline = last_message + stale_after_s
            if keepalive is not None:
                deadline = min(deadline, next_keepalive)
            try:
                # Cancelling recv() is safe in websockets >= 13: no message is lost.
                text = await asyncio.wait_for(ws.recv(), timeout=max(deadline - now, 0.0))
            except TimeoutError:
                if time.monotonic() - last_message >= stale_after_s:
                    raise StreamStaleError(
                        f"{name}: no data received for {stale_after_s} s, stream is stale"
                    ) from None
                continue  # woke up only to send the keepalive
            recv_ts_ns = time.time_ns()
            recv_mono_ns = time.monotonic_ns()
            last_message = recv_mono_ns / 1e9
            if isinstance(text, bytes):
                text = text.decode()
            try:
                queue.put_nowait(make_record("ws", recv_ts_ns, recv_mono_ns, text, conn=name))
            except asyncio.QueueFull as e:
                raise QueueOverflowError(
                    f"Queue full ({queue.maxsize} items), consumer too slow"
                ) from e
