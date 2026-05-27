# Binance USD-M Manual Entry Position Manager

This project now runs as a local manual-entry position manager for Binance USD-M futures.

- The signal server relays strategy state to the dashboard.
- The trend leader still publishes candidate signals.
- The follower monitors balances and open positions.
- You open positions manually.
- The bot manages exits only (SL/profit-lock/trailing/close).
- The bot does not open new positions.

## Run

Start:
- `npm start`

Stop:
- `npm stop`

## Dashboard

While running, open `http://localhost:8787/`.

The dashboard now shows:
- recent strategy signals from the leader
- follower health and pause state
- open-position summaries and orphan/protection status

Signals are still recorded in the dashboard even when the follower is paused for funds or API issues. They are simply not broadcast for execution because execution has been removed.

## Setup

1. Run `npm i`.
2. Copy `.env.example` to `.env`.
3. Set `LEADER_TOKEN`, `FOLLOWER_TOKEN`, and Binance API credentials for live position management.

If Binance keys are missing, the follower stays in dry-run-safe monitoring mode instead of crashing.

## Current Behavior

- The leader is started by `npm start` and continues producing strategy signals.
- The follower authenticates, polls funds, and polls open positions.
- Incoming signals are observed only; they are not converted into entry orders.
- For existing open positions, follower computes managed stop/profit-lock/trailing levels and sends close-only orders when triggers are hit.
- The dashboard shows recent signals and live protection/orphan stats.

## Notes

- If funds checks fail, verify futures wallet collateral, API permissions, and Binance IP restrictions.
- Close orders are reduce-only/close-side management orders for already open positions.
