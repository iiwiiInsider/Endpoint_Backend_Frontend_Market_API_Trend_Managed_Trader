# Profit share notes

This repo implements **calculation only**.

A typical 30% performance fee uses a **high-water mark** so followers only pay for net new profits:
- `baseline = max(previousHwm, periodStartEquity)`
- `profitAboveHwm = max(0, periodEndEquity - baseline)`
- `fee = profitAboveHwm * 0.30`

Automating collection/withdrawals is intentionally not included.
