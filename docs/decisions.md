# Decisions

Each entry: the problem, the choice, the rejected alternative.

## 2026-12-24: One repository, as a uv workspace

- **Problem:** the trading strategies will need the collector's data loaders and shared research
  code. In separate repositories, versions drift apart and one change needs several commits.
- **Choice:** one repository, `trading-strategies`, with one folder per package. The collector
  moved to `marketdata/` with its history and its import name, `market_data_collector`. The root
  holds one lockfile, one virtual environment and the shared ruff, mypy and pytest settings.
  Each package declares its own runtime dependencies. Commands run from the root, where `data/`
  and `logs/` are. `core/` and `strategies/` are created when the first strategy starts.
- **Rejected:** one repository per project, and a single package holding everything, which would
  give the collector on the server every strategy's dependencies.

## 2026-12-24: A planned restart every day at 23:50 UTC

- **Problem:** replay must start from the beginning of a run, because the state of the books is
  built up from there. A collector that runs for weeks makes one day impossible to rebuild alone.
- **Choice:** a systemd timer restarts each collector at 23:50 UTC. Rebuilding a day then needs
  ten extra minutes of raw data. It also bounds the memory that grows while a book stays in sync.
- **Against it:** a gap of a few seconds every day. Accepted because Binance closes connections
  every 24 hours anyway, and 23:50 avoids the funding times.
- **Rejected:** saving the state of the books in the raw archive. No gap, but more code, and a
  wrong saved state would be replayed as if it were true.

## 2026-12-24: The daily report fails when data is missing

- **Problem:** the report passed on an empty day, so a total outage looked healthy. It also loaded
  two days of order book at once, about 30 GB for BTC and ETH at the measured rate.
- **Choice:** compare the tables with what each run was asked to record (its `start` record), and
  read files in pieces, keeping one entry per message. Trades missing while the book was live
  now fail the report; trades missed during a disconnect are only counted.
- **Rejected:** a separate configuration of expected symbols, which could disagree with what the
  collector really ran.

## 2026-12-24: Trade size without hidden retail orders is stored

- **Problem:** Binance trades include fills of RPI orders, which the book never shows, so trades
  can look larger than the visible book.
- **Choice:** store Binance's `nq` as `qty_ex_rpi_steps`, next to the full quantity.
- **Rejected:** leaving it in the raw archive only. Every study comparing trades with the book
  would need a replay first.

## 2026-12-24: What to record live, and what to download

- **Problem:** the plan assumed that most data cannot be downloaded later. Checked against the
  venues, part of it can: Binance publishes trades, candles, funding and 5-minute open interest.
- **Choice:** record live only what is not published: books, best bid/ask, Hyperliquid, and later
  the bid/ask of all perps, Deribit quotes with sizes and Polymarket books. Live trades stay for
  the four main coins, because they carry our receive time. Coins: BTC, ETH, SOL (liquid on both
  venues) and HYPE (Hyperliquid's own coin, with a wider spread there).
- **Rejected for now:** the Binance spot order book. It has its own sync rules and no strategy
  needs it yet.

## 2026-12-24: The example notebook is deleted

- **Problem:** `examples/quickstart.ipynb` was not tested and mixed loading data with research.
- **Choice:** a short loading example in `marketdata/README.md`.
- **Rejected:** keeping it as documentation: it would go stale without anyone noticing.

## 2026-12-24: Finish every feed before renting the server

- **Problem:** the first feeds could already run on a server while the others are written, or the
  server could wait until the collector is complete.
- **Choice:** complete the collector first: all-perps snapshot, history scripts, Deribit,
  Hyperliquid 20-level polling, Polymarket. Then one server setup, sized on the real volume.
- **Against it:** what cannot be downloaded later is lost for every day of waiting. The all-perps
  snapshot comes first because it is small and the funding strategy depends on it.
- **Rejected:** server first, then one feed at a time.
