"""
WebSocket reader task: receive, timestamp, enqueue. Nothing else.

It stays minimal so that receive timestamps are taken as close to arrival as possible and
so that it never waits on the consumer. It does not even decode JSON: the consumer archives
the text exactly as received, then parses it (binance.py).

Liveness: the websockets library answers server pings automatically and sends its own
(ping_interval 20 s in websockets 17.1). Binance closes connections after 24 h; that
surfaces as the reader ending, and the supervisor reconnects.
"""

import asyncio
import time

import websockets


class StreamError(Exception):
    """WebSocket stream stopped delivering data, resync needed"""


class StreamClosedError(StreamError):
    """Reader task ended (connection closed or failed)"""


class StreamStaleError(StreamError):
    """Connection open but no data received for too long"""


class QueueOverflowError(StreamError):
    """Queue full, consumer too slow: messages would be dropped, so the book is unusable"""


async def connect_to_websocket(url: str, queue: asyncio.Queue) -> None:
    """
    Read messages forever and put (recv_ts_ns, recv_mono_ns, message_text) into the queue.
    Never blocks on a full queue: dropping a message would silently corrupt the book, so it
    raises QueueOverflowError and the supervisor resyncs.
    """
    async with websockets.connect(url) as ws:
        async for message in ws:
            recv_ts_ns = time.time_ns()
            recv_mono_ns = time.monotonic_ns()
            try:
                queue.put_nowait((recv_ts_ns, recv_mono_ns, message))
            except asyncio.QueueFull as e:
                raise QueueOverflowError(
                    f"Queue full ({queue.maxsize} items), consumer too slow"
                ) from e
