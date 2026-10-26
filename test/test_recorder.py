from decimal import Decimal

import pyarrow.parquet as pq
import pytest

from market_data_collector import recorder as rec
from market_data_collector.events import DepthUpdate
from market_data_collector.instruments import Instrument
from market_data_collector.storage import NS_PER_HOUR, raw_files, read_raw

BTC = Instrument("BTCUSDT", Decimal("0.10"), Decimal("0.001"))
T0 = 493_000 * NS_PER_HOUR


def update(recv_ts_ns):
    return DepthUpdate("BTCUSDT", 9, 11, 8, 1, 1, recv_ts_ns, 0, ((100, 1),), ())


def test_writes_raw_and_parquet_and_publishes_on_exit(tmp_path):
    with rec.Recorder(tmp_path, "v", "BTCUSDT", run_id="RUN") as recorder:
        recorder.raw("depth", T0, 5, '{"e": "depthUpdate"}')
        recorder.update(update(T0), BTC)

    (raw_file,) = raw_files(tmp_path, "v", "BTCUSDT")
    assert list(read_raw(raw_file)) == [
        {"kind": "depth", "recv_ts_ns": T0, "recv_mono_ns": 5, "data": '{"e": "depthUpdate"}'}
    ]
    (parquet_file,) = tmp_path.rglob("*.parquet")
    assert pq.read_table(parquet_file).num_rows == 1
    assert not list(tmp_path.rglob("*.part"))


def test_writer_thread_failure_surfaces_as_writer_error(tmp_path, monkeypatch):
    recorder = rec.Recorder(tmp_path, "v", "BTCUSDT", run_id="RUN")

    def broken_write(record):
        raise OSError("No space left on device")

    monkeypatch.setattr(recorder._raw, "write", broken_write)

    with pytest.raises(rec.WriterError), recorder:
        recorder.raw("depth", T0, 0, "{}")
        recorder._thread.join(timeout=5)  # wait until the thread has failed
        recorder.raw("depth", T0, 0, "{}")  # the loop side notices on its next call


def test_full_queue_raises_instead_of_blocking(tmp_path):
    recorder = rec.Recorder(tmp_path, "v", "BTCUSDT", run_id="RUN", max_queue=1)
    # Thread not started (no `with`): nothing drains the queue.
    recorder.raw("depth", T0, 0, "{}")
    with pytest.raises(rec.WriterError, match="queue full"):
        recorder.raw("depth", T0, 0, "{}")
