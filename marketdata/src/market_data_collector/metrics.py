"""
Operational metrics, logged once a minute by a task beside the consumer loop:
- messages/s per (symbol, stream) and queue depths (is the collector keeping up?);
- recv - exch latency percentiles per stream (network + clock offset: only meaningful when
  the clock is disciplined, see clock offset);
- disk: free space, write rate, and hours until full, with a warning and a critical level;
- clock offset from chrony (`chronyc -c tracking`), when available.

Nothing here feeds back into what is recorded.
"""

import asyncio
import logging
import shutil
import statistics
import time
from collections import Counter
from pathlib import Path

from market_data_collector.core import VenueCore

logger = logging.getLogger(__name__)

DISK_WARN_FREE_PCT = 15.0
DISK_CRITICAL_FREE_PCT = 5.0
CLOCK_WARN_OFFSET_MS = 50.0


def percentile_text(samples: list[int]) -> str:
    """'p50/p99/max' of integer samples, or '-'."""
    if not samples:
        return "-"
    ordered = sorted(samples)
    p99 = ordered[min(len(ordered) - 1, int(0.99 * len(ordered)))]
    return f"{statistics.median(ordered):.0f}/{p99}/{ordered[-1]}"


class DiskMonitor:
    """Free space and write rate of the filesystem holding the data directory."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._last: tuple[float, int] | None = None  # (monotonic s, used bytes)

    def check(self) -> str:
        path = self._path if self._path.exists() else Path(".")
        usage = shutil.disk_usage(path)
        now = time.monotonic()
        free_pct = 100 * usage.free / usage.total
        rate = 0.0
        if self._last is not None and now > self._last[0]:
            rate = max(0.0, (usage.used - self._last[1]) / (now - self._last[0]))
        self._last = (now, usage.used)
        hours_left = usage.free / rate / 3600 if rate > 0 else float("inf")
        text = (
            f"disk free {usage.free / 1e9:.1f} GB ({free_pct:.1f} %), "
            f"writing {rate / 1e6:.2f} MB/s, full in {hours_left:.0f} h"
        )
        if free_pct < DISK_CRITICAL_FREE_PCT:
            logger.critical(f"DISK ALMOST FULL: {text}")
        elif free_pct < DISK_WARN_FREE_PCT:
            logger.warning(f"Disk filling up: {text}")
        return text


async def clock_offset_ms() -> float | None:
    """
    System clock offset from chrony in ms, or None if chronyc is not available.
    Field 5 of `chronyc -c tracking` is the "System time" offset in seconds (chrony's
    tracking report; to be confirmed on the server's chrony version).
    """
    if shutil.which("chronyc") is None:
        return None
    try:
        proc = await asyncio.create_subprocess_exec(
            "chronyc", "-c", "tracking",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )  # fmt: skip
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=5)
        return float(out.decode().split(",")[4]) * 1000
    except (OSError, TimeoutError, ValueError, IndexError) as e:
        logger.warning(f"chronyc tracking failed: {e!r}")
        return None


class Heartbeat:
    """Builds the per-minute metrics block for one venue process."""

    def __init__(self, core: VenueCore, data_dir: Path) -> None:
        self._core = core
        self._disk = DiskMonitor(data_dir)
        self._last_counts: Counter[tuple[str, str]] = Counter()
        self._last_mono = time.monotonic()

    def rates(self) -> str:
        now = time.monotonic()
        elapsed = max(now - self._last_mono, 1e-9)
        counts = Counter(self._core.counts)
        text = ", ".join(
            f"{symbol} {kind} {(n - self._last_counts[(symbol, kind)]) / elapsed:.1f}/s"
            for (symbol, kind), n in sorted(counts.items())
        )
        self._last_counts, self._last_mono = counts, now
        return text or "none"

    def latency(self) -> str:
        text = ", ".join(
            f"{kind} {percentile_text(samples)}"
            for kind, samples in sorted(self._core.latency_ms.items())
        )
        self._core.latency_ms.clear()
        return text or "-"

    async def lines(self, queue_size: int, writer_queue: int) -> list[str]:
        offset = await clock_offset_ms()
        clock = (
            "clock offset n/a (no chronyc)" if offset is None else f"clock offset {offset:.2f} ms"
        )
        if offset is not None and abs(offset) > CLOCK_WARN_OFFSET_MS:
            logger.warning(f"Clock offset {offset:.1f} ms: receive timestamps are off")
        return [
            f"rates: {self.rates()}; queue {queue_size}, writer queue {writer_queue}",
            f"recv-exch ms p50/p99/max: {self.latency()}; {clock}",
            self._disk.check(),
            *self._core.summary(),
        ]
