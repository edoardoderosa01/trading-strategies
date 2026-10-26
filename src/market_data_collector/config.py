"""
Collector settings and logging setup.

Plain constants while the collector runs one symbol; a typed YAML config replaces them
when several symbols and streams arrive (spec slice 6). Endpoints verified 2026-10-13.
"""

import logging
import time
from pathlib import Path

VENUE = "binance_usdm"  # used in data paths and the parquet venue column
SYMBOL = "BTCUSDT"
LIMIT = 1000  # REST snapshot depth per side; 1000 is the endpoint maximum (weight 20)
SPEED = 100  # diff-depth update speed, ms

REST_URL = "https://fapi.binance.com/fapi/v1/depth"
INFO_URL = "https://fapi.binance.com/fapi/v1/exchangeInfo"

DATA_DIR = Path("data")


def build_ws_url(symbol: str = SYMBOL, speed: int = SPEED) -> str:
    """Diff-depth stream URL. Depth is served on the /public route (spec section 4.1)."""
    return f"wss://fstream.binance.com/public/ws/{symbol.lower()}@depth@{speed}ms"


def setup_logging(log_file: str = "logs/collector.log") -> None:
    """
    Log to file and stderr with UTC ISO-8601 timestamps.
    Known limitation: FileHandler writes synchronously on the event loop. At a few lines
    per minute this is negligible; move to a QueueHandler before logging per message.
    """
    Path(log_file).parent.mkdir(parents=True, exist_ok=True)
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
