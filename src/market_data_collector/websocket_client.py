"""
WebSocket reader task: receive, timestamp, enqueue. Nothing else.

It stays minimal so that receive timestamps are taken as close to arrival as possible and
so that it never waits on the consumer. Parsing into typed events happens in the consumer
(main.py), which keeps the raw message available for the raw archive (slice 5).

Liveness: the websockets library answers server pings automatically and sends its own
(ping_interval 20 s in websockets 17.1). Binance closes connections after 24 h; that
surfaces as the reader ending, and the supervisor reconnects.
"""

import asyncio
import json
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
    Read messages forever and put (recv_ts_ns, recv_mono_ns, message_dict) into the queue.
    Never blocks on a full queue: dropping a message would silently corrupt the book, so it
    raises QueueOverflowError and the supervisor resyncs.
    """
    async with websockets.connect(url) as ws:
        async for message in ws:
            # Stamp before parsing, so JSON decoding time is not counted as network time.
            recv_ts_ns = time.time_ns()
            recv_mono_ns = time.monotonic_ns()
            parsed_msg = json.loads(message)
            try:
                queue.put_nowait((recv_ts_ns, recv_mono_ns, parsed_msg))
            except asyncio.QueueFull as e:
                raise QueueOverflowError(
                    f"Queue full ({queue.maxsize} items), consumer too slow"
                ) from e
