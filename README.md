# trading-strategies

A personal research project on crypto perpetual futures. It records exchange market data and will use it to research and paper trade a small number of strategies. Today only the market data part exists.

## Structure

| Folder | Content |
|---|---|
| [`marketdata/`](marketdata/README.md) | Records, checks and loads order books, trades and funding from Binance and Hyperliquid |
| [`docs/`](docs/) | [Architecture](docs/architecture.md), [decisions](docs/decisions.md) and [research standards](docs/research_standards.md) |

Planned, created when the first strategy starts: `core/` for shared research code and `strategies/` with one folder per strategy.

## Strategies

| Strategy | Hypothesis | Status | Net result | Verdict |
|---|---|---|---|---|
| None yet | | | | |

## How to run it

You need [uv](https://docs.astral.sh/uv/). Run everything from the repository root.

```bash
uv sync                                             # install into .venv
uv run pytest                                       # run the tests
uv run market-data-collector --venue binance_usdm   # record until Ctrl+C, into data/
```

More commands are in [`marketdata/README.md`](marketdata/README.md).

## How it was built

I choose the questions, hypotheses, research design and risk limits, and I review and decide what is accepted. Much of the code is written with Claude Code under my direction. Design decisions and their reasons are in [`docs/decisions.md`](docs/decisions.md).
