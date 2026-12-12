# Public evals

These cases show what "works as intended" means. Run them against your engine as often as you like. We'll grade with a larger hidden set of the same kinds of checks: other symbols, other operators, deeper nesting. Make your engine handle the general case, not just the cases here.

## Run

Python 3.8+, no dependencies:

```bash
python3 run_evals.py --url https://your-engine.example.com
python3 run_evals.py --url ... --only daily              # validation | crud | daily | fundamentals | stream
```

Restart check (level 3):

```bash
python3 run_evals.py --url ... --only stream --save-state state.json
# kill -9 your engine, start it again, then right away:
python3 run_evals.py --url ... --after-restart state.json
```

At the end the script prints passes per section and an estimated score for the levels the run covers (1, 2 and 3). It exits non-zero if anything fails.

## What's covered

| Section | Cases | Checks |
| --- | --- | --- |
| Validation | V01–V08 | `400` with a reason for an unsupported interval, unknown operator or operand, missing side, empty symbols or broken JSON; `201` with `rule_id` for valid rules |
| CRUD | C01–C05 | create, list, delete; users don't see each other's rules |
| Daily | D01–D13 | `backtest?days=30` returns exactly the expected alerts: no misses, no extras, no repeats |
| Fundamentals | F01–F03 | the same backtest check with `field` (level 6): a path into `/earnings` with an array index, field compared with field, a path that doesn't exist for an ETF |
| Stream | S01–S05 | an always-true rule fires exactly once, an always-false one never does, `crosses_above` doesn't fire without an actual crossing, `any` works, forex works; alerts have every field, `triggered_at` is not after `detected_at`, users don't see each other's alerts |
| Restart | R01–R03 | rules survive `kill -9`, alerts aren't repeated, the stream is live again within 30 s |

## Formats the script expects

- `GET .../backtest` returns `{"alerts": [{"symbol": "AAPL", "triggered_at": "2026-11-11", ...}]}` (a bare list also works). The script compares by symbol and date.
- `GET .../alerts?since=` takes an RFC 3339 time, for example `2026-12-12T10:00:00Z`.
- `GET .../rules` returns `{"rules": [...]}` or a bare list, and each item has a `rule_id`.
- Times can be RFC 3339 strings or unix seconds or milliseconds.

## Daily expectations

The expected alerts in `public_cases.json` come from Twelve Data daily candles and the API's `rsi`/`sma` values. Only closed candles count, and a trading day is a day with a daily candle from the API for that symbol:

- **Stocks and ETFs:** 30 US trading days, 2026-10-30 to 2026-12-11.
- **Crypto and forex:** the API has a candle for every calendar day, so 30 days are 2026-11-12 to 2026-12-11. Today's candle is still open and doesn't count.

`public_candles.json` has those exact values (date, close, rsi_14, sma_20) for every symbol in the public cases, plus a few earlier days and the `/earnings` responses for AAPL and MSFT, so you can see why a case expects what it does.

The crypto and forex cases go stale at 00:00 UTC on Dec 13 (04:00 Dubai time), the stock cases on Monday, Dec 14. Every case is built so that its result doesn't depend on how you treat the first day of the window.
