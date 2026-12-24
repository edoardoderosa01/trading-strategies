# Architecture

## The parts

```
trading-strategies/
├── marketdata/    facts: record, store, check and load market data
├── core/          planned: research code shared by the strategies
├── strategies/    planned: one folder per strategy
└── docs/
```

The root holds one lockfile, one virtual environment and the shared ruff, mypy and pytest settings. Each package declares its own runtime dependencies, so the server that records data does not install what a strategy needs.

## Import rules

```
strategies/a ──┐
               ├──> core ──> marketdata
strategies/b ──┘
```

- Strategies may import `core` and `marketdata`, never each other. Code needed by two strategies moves to `core`.
- `core` may import `marketdata`. `marketdata` imports neither.
- Anything that needs a model or an opinion stays out of `marketdata`. "The best bid was 100" is a fact. "The fair price was 100.2" is an opinion.

The rules are a convention for now: no tool enforces them.

## How data flows through marketdata

```
exchange
   │  WebSocket messages and REST responses
   ▼
queue ──> 1. save the raw record ──────────> data/raw/      (source of truth)
          2. venue core decides ──────────> data/parquet/  (derived)
                                                 │
                                                 ├──> validate   daily quality report
                                                 └──> research   load without look-ahead

data/raw/ ──> replay ──> same venue core ──> the same tables again
```

1. **Everything becomes a record.** WebSocket messages, REST responses, connects and disconnects pass through one queue, in one order.
2. **Raw first.** Each record is handed to the raw archive before any decision is made from it.
3. **The venue core only sees records.** It has no clock, no network and no randomness, so the same records always give the same decisions. Replay relies on this: after fixing a parser bug, the tables can be rebuilt from raw. Replay works by run (one collector process), and a planned restart at 23:50 UTC keeps runs short enough to rebuild a single day.
4. **Writing happens in a separate thread.** Compression and disk writes would otherwise delay reading messages and distort receive times.

## Failures

| What happens | Reaction |
|---|---|
| Gap or malformed message for one symbol | Only that symbol resyncs |
| Connection lost, silent, or queue full | Every book is marked down; reconnect with increasing delays |
| Crossed Binance book, or writing fails | The process stops with an error; on a server, systemd restarts it |
| Process killed | Up to about 60 s of raw data can be lost; unfinished tables are rebuilt with replay |
| Nothing recorded, or one stream silent all day | The daily report fails |

## Adding a venue

Write a module for its raw formats, a core for its decisions and an adapter in `venues.py`. The runner and replay stay the same if the new data fits the existing tables. Options and prediction markets will probably need new ones.
