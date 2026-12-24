# marketdata

Records live market data from Binance USDⓈ-M futures and Hyperliquid perps, by default for BTC, ETH, SOL and HYPE.

**Why record it:** a backtest needs to know what was visible at each moment, and when it arrived. Recording it ourselves gives our own receive time for every message, and keeps the original messages so mistakes in our code can be repaired later.

**Status:** the code is tested, but it has not yet run around the clock on a server. There is no research dataset yet.

## What is recorded

| Table | Content | Binance | Hyperliquid |
|---|---|---|---|
| `depth` | Order book changes, plus full snapshots | Changes every 100 ms | `top20` and `top5` books |
| `bbo` | Best bid and ask | yes | yes |
| `trades` | Trades with the taker's side | Aggregated trades, also without hidden retail fills (`qty_ex_rpi_steps`) | Individual fills |
| `funding` | Mark price, index price, funding rate | Every second | Also open interest |
| `status` | When each book was live or down, and why | yes | yes |
| `checks` | Our book compared with a REST snapshot | yes | not possible |

Every message is first saved unchanged in `data/raw/` (compressed JSON lines). The tables in `data/parquet/` are derived from it and can be rebuilt.

On-grid prices and quantities are stored as integers (number of ticks or steps). Mark price, index price and funding are exact decimals. Times are UTC, with the unit in the column name.

## How the book is kept correct

**Binance** sends only changes, so one missed message makes the book wrong from then on.

1. Buffer the changes, then request a full snapshot.
2. Drop changes older than the snapshot. The first one applied must overlap it: `U <= lastUpdateId <= u`.
3. Each later change must continue the previous one: `pu` equals the previous `u`. If not, a message was lost: mark the book as down and start again.
4. After every change, check that the best bid is below the best ask. If not, stop: our own logic is wrong.
5. About every five minutes, compare the top 20 levels with an independent REST snapshot.

**Hyperliquid** sends the whole visible book each time, so nothing has to be aligned. We store the differences between consecutive snapshots. A long silence is marked as `stale`.

At the start of each UTC hour the full book is saved again, so an hour can be read without the previous ones.

## Complexity

`L` = price levels on one side of the book (about 1,000 after a Binance snapshot, at most 20 on Hyperliquid), `n` = levels requested, `R` = depth rows read, `G` = sample times, `P` = distinct prices touched since the last snapshot.

| Operation | Time | Extra memory | How often |
|---|---|---|---|
| Change the quantity of a level | O(1) | O(1) | Very often |
| Add or remove a level | about O(log L), amortised | O(1) | Very often |
| Best bid, best ask, crossed check | O(1) | O(1) | Every message |
| Load a snapshot | O(L log L) | O(L) | At each resync |
| Hourly full copy of the book | O(L) | O(L) | Once an hour |
| Daily report (`validate`) | O(rows of the day) | O(messages of one symbol) | Once a day |
| Compare two Hyperliquid snapshots | O(L log L), with L at most 20 | O(L) | Every book message |
| Rebuild sampled books (`research.book_frames`) | O(R log L + G(log L + n)) | O(R + G n) | In research |
| Live Binance book, in total | | O(L + P) | |

The book uses a sorted map (`SortedDict`). A plain dictionary changes a level just as fast, but finding the best price would mean scanning all `L` levels, and that is needed after every message.

`P` grows for as long as a book stays in sync. The planned daily restart on the server bounds it.

The report reads the files in pieces: 108 million synthetic depth rows, about one day of BTC, took 3 seconds and 240 MB (2026-12-24).

## Known limitations

- **Hidden retail orders (Binance RPI).** They are excluded from the depth, best bid/ask and REST book feeds, but their trades are included in the aggregated trades. Trades can therefore print against size the book never showed; `qty_ex_rpi_steps` is the quantity without them ([Binance docs](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams), checked 2026-12-24).
- **Binance depth starts at 1,000 levels per side.** A deeper level is unknown until it changes.
- **Hyperliquid changes are inferred.** What happens between two snapshots is not visible. We measured a median of about 18.4 s between `top20` snapshots and 0.53 s for `top5` (2026-12-24). `top20` was at 5.4 s in October: the exchange changes this pace.
- **Hyperliquid losses are harder to see.** We have no sequence number to check, so only long silences are detected.
- **Missed Binance trades are found the day after, not live.** The daily report fails if trade ids are missing while the book was live. Trades missed during a disconnect are only counted.
- **A planned gap every day.** On the server each collector restarts at 23:50 UTC, which costs a few seconds of data, so that every day can be rebuilt on its own.
- **A dead connection can count as live for a moment.** After the last message a book stays marked live until the silence is noticed (10 s) or the connection has closed (up to 1 s).
- **Latency needs a synchronised clock.** Numbers recorded on a laptop are not reliable.

## How to run it

From the repository root:

```bash
# Record. One process per venue; Ctrl+C stops it cleanly.
uv run market-data-collector --venue binance_usdm
uv run market-data-collector --venue hyperliquid --symbols BTC,ETH --streams depth,trades

# Rebuild one day from the raw messages into another folder, and check that it is
# identical to the live tables. Without --date it rebuilds everything.
uv run market-data-replay data replayed --venue binance_usdm --date 2026-12-23 --check

# Quality report for one UTC day (default: yesterday).
uv run market-data-validate data --venue binance_usdm --date 2026-12-23
```

The report fails if there is no data for the day or for a requested stream, a book was live for less than 99.5% of the day, an update id is duplicated, trades are missing while the book was live, or the book differs from a REST snapshot.

To load the data in Python (every value at time *t* was received at or before *t*):

```python
from market_data_collector import research as r

window = {"start": "2026-12-23 15:00", "end": "2026-12-23 16:00"}  # UTC; hours, not whole days
book = r.book_frames("data", "binance_usdm", "BTCUSDT", "full", **window, every="1s", levels=5)
trades = r.trades("data", "binance_usdm", "BTCUSDT", **window)
quotes = r.bbo("data", "hyperliquid", "BTC", **window)
joined = r.asof(book, trades[["time", "price"]])  # last trade known at each second
```

Rows are empty while a book was down. Prices are floats, for analysis only.

The files for running it on a Linux server are in [`deploy/`](deploy/); they have not been used on a real server yet.
