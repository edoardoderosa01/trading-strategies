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
