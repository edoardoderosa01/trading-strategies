"""
Collector settings and logging setup.

Plain constants plus command-line flags (main.py): one process per venue, symbols and
streams chosen on the command line. Endpoints verified live 2026-10-26.
"""

import logging
import time
from pathlib import Path

DATA_DIR = Path("data")
LOG_DIR = Path("logs")

# Binance USDⓈ-M futures REST (WebSocket URLs are built in binance.py).
BINANCE_DEPTH_URL = "https://fapi.binance.com/fapi/v1/depth"
BINANCE_INFO_URL = "https://fapi.binance.com/fapi/v1/exchangeInfo"
SNAPSHOT_LIMIT = 1000  # REST snapshot depth per side; 1000 is the endpoint maximum (weight 20)
CHECK_LIMIT = 20  # REST-consistency check snapshot depth (weight 2)

# Hyperliquid.
HYPERLIQUID_INFO_URL = "https://api.hyperliquid.xyz/info"
HYPERLIQUID_WS_URL = "wss://api.hyperliquid.xyz/ws"


def setup_logging(log_file: Path | None = None) -> None:
    """
    Log to file and stderr with UTC ISO-8601 timestamps.
    Known limitation: FileHandler writes synchronously on the event loop. At a few lines
    per minute this is negligible; move to a QueueHandler before logging per message.
    """
    log_file = log_file or LOG_DIR / "collector.log"
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logging.Formatter.converter = time.gmtime  # UTC, matching the "Z" suffix below
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
        handlers=[
            logging.FileHandler(log_file),
            logging.StreamHandler(),
        ],
    )
