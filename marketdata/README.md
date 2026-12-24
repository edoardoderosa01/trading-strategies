# marketdata

Records live market data from Binance USDⓈ-M futures and Hyperliquid perps, by default for BTC and ETH.

**Why record it:** a backtest needs to know what was visible at each moment, and when it arrived. Recording it ourselves gives our own receive time for every message, and keeps the original messages so mistakes in our code can be repaired later.

**Status:** the code is tested, but it has not yet run around the clock on a server. There is no research dataset yet.

## What is recorded

| Table | Content | Binance | Hyperliquid |
|---|---|---|---|
| `depth` | Order book changes, plus full snapshots | Changes every 100 ms | `top20` and `top5` books |
| `bbo` | Best bid and ask | yes | yes |
| `trades` | Trades with the taker's side | Aggregated trades | Individual fills |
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
| Compare two Hyperliquid snapshots | O(L log L), with L at most 20 | O(L) | Every book message |
| Rebuild sampled books (`research.book_frames`) | O(R log L + G(log L + n)) | O(R + G n) | In research |
| Live Binance book, in total | | O(L + P) | |

The book uses a sorted map (`SortedDict`). A plain dictionary changes a level just as fast, but finding the best price would mean scanning all `L` levels, and that is needed after every message.

`P` grows for as long as a book stays in sync, so memory should be watched on long runs.

## Known limitations

- **Hidden retail orders (Binance RPI).** They are excluded from the depth, best bid/ask and REST book feeds, but their trades are included in the aggregated trades. Trades can therefore print against size the book never showed ([Binance docs](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams), checked 2026-12-24).
- **Binance depth starts at 1,000 levels per side.** A deeper level is unknown until it changes.
- **Hyperliquid changes are inferred.** What happens between two snapshots is not visible. We measured a median of about 5.4 s between `top20` snapshots and 0.54 s for `top5` (2026-10-26).
- **Hyperliquid losses are harder to see.** We have no sequence number to check, so only long silences are detected.
- **Missed Binance trades are counted, not marked live.** The daily report shows jumps in trade ids, but they do not make it fail.
- **Latency needs a synchronised clock.** Numbers recorded on a laptop are not reliable.

## How to run it

From the repository root:

```bash
# Record. One process per venue; Ctrl+C stops it cleanly.
uv run market-data-collector --venue binance_usdm
uv run market-data-collector --venue hyperliquid --symbols BTC,ETH --streams depth,trades

# Rebuild the tables from the raw messages, into another folder.
uv run market-data-replay data replayed --venue binance_usdm

# Quality report for one UTC day (default: yesterday).
uv run market-data-validate data --venue binance_usdm --date 2026-12-23
```

The report fails if a book was live for less than 99.5% of the day, an update id is duplicated, or the book differs from a REST snapshot.

To load the data in Python, see [`examples/quickstart.ipynb`](examples/quickstart.ipynb). The files for running it on a Linux server are in [`deploy/`](deploy/); they have not been used on a real server yet.
