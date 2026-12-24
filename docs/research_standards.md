# Research standards

The checklist for every signal, backtest and model. It is written before there are any results, so that the rules cannot be bent to save a strategy.

Based mainly on Marcos López de Prado, *Advances in Financial Machine Learning* (AFML), in our own words. Chapter numbers show where to read more.

A review reports each point as **pass**, **fail** or **does not apply**, with the reason.

## Every strategy

1. **Hypothesis first.** The hypothesis, and who is on the losing side, are written before any result.
2. **Backtests reject.** A backtest is for rejecting ideas, not for improving them (ch. 11).
3. **No look-ahead.** Nothing is used before the moment it was received. The universe includes delisted assets.
4. **No leakage.** When outcomes overlap in time, training and test data are purged (overlapping samples removed) and separated by an embargo (a waiting period) (ch. 7).
5. **Every run is counted.** Report the deflated Sharpe ratio, which corrects for the number of attempts (ch. 14). With many variants, also report the probability of overfitting (ch. 11).
6. **More than one path.** Test more than one historical path where possible (ch. 12, 13).
7. **Net results.** Results are net of costs, with uncertainty, drawdown and worst day (ch. 14, 15).
8. **Stated fills.** Write down the assumptions on latency, queue position and market impact, and show how the result changes when they get worse. A displayed price is not a guaranteed fill. (Our own rule, not from the book.)
9. **Locked final test.** The final test period stays locked until the design is frozen, and is used once.

## Only where relevant

- Activity-based bars instead of time bars (ch. 2); labels and sample weights (ch. 3, 4).
- Machine learning, only if it beats a simple baseline out of sample (ch. 6 to 9).
- Position size from predicted probability (ch. 10); portfolio weights (ch. 16).
- Order-flow and liquidity measures (ch. 19).

## Rules for using the book

- Its methods are options to test, not automatic best practice. Say when a simpler one is enough.
- Claude Code does not have the book. When a detail matters, it says that it is working from memory and asks for the chapter to be checked.
