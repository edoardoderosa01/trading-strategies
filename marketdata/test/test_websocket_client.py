import asyncio

import pytest

from market_data_collector import websocket_client as wc


class FakeWebSocket:
    """recv() returns the scripted messages, then waits forever (a silent connection)."""

    def __init__(self, messages):
        self.messages = list(messages)
        self.sent = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False

    async def send(self, message):
        self.sent.append(message)

    async def recv(self):
        if self.messages:
            return self.messages.pop(0)
        await asyncio.sleep(3600)


def run_reader(monkeypatch, fake, queue, **kwargs):

    def connect(url, close_timeout):
        assert close_timeout <= 1  # a slow close keeps a dead book marked live
        return fake

    monkeypatch.setattr(wc.websockets, "connect", connect)
    return asyncio.run(wc.read_connection("public", "ws://fake", queue, **kwargs))


def test_messages_become_ws_records_with_receive_times(monkeypatch):
    queue = asyncio.Queue()
    with pytest.raises(wc.StreamStaleError):
        run_reader(monkeypatch, FakeWebSocket(['{"u": 1}']), queue, stale_after_s=0.05)
    record = queue.get_nowait()
    assert list(record) == ["kind", "recv_ts_ns", "recv_mono_ns", "conn", "data"]
    assert (record["kind"], record["conn"], record["data"]) == ("ws", "public", '{"u": 1}')
    assert record["recv_ts_ns"] > 0 and record["recv_mono_ns"] > 0


def test_full_queue_raises_overflow(monkeypatch):
    fake = FakeWebSocket(['{"u": 1}', '{"u": 2}', '{"u": 3}'])
    with pytest.raises(wc.QueueOverflowError):
        run_reader(monkeypatch, fake, asyncio.Queue(maxsize=2))


def test_silent_connection_raises_stale(monkeypatch):
    with pytest.raises(wc.StreamStaleError):
        run_reader(monkeypatch, FakeWebSocket([]), asyncio.Queue(), stale_after_s=0.05)


def test_subscriptions_sent_on_connect_and_keepalive_while_quiet(monkeypatch):
    fake = FakeWebSocket([])
    with pytest.raises(wc.StreamStaleError):
        run_reader(
            monkeypatch,
            fake,
            asyncio.Queue(),
            subscribe=('{"method": "subscribe"}',),
            keepalive='{"method": "ping"}',
            keepalive_every_s=0.02,
            stale_after_s=0.1,
        )
    assert fake.sent[0] == '{"method": "subscribe"}'
    assert fake.sent.count('{"method": "ping"}') >= 2
