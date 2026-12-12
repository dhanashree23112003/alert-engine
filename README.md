# Alert engine

Solution for the [Twelve Data backend track](https://github.com/twelvedata/hackathon-backend).
Traders describe events as rules, the engine watches the market and alerts exactly once each time one happens.

- Live: <https://alert-engine-production-241c4e51.up.railway.app>
- API description for agents: [`/openapi.json`](https://alert-engine-production-241c4e51.up.railway.app/openapi.json)
- Flowchart: [the whole system, and every step from rule to alert](docs/alert-engine-flowchart.pdf) (PDF, 2 pages)

## Run

Needs Go 1.27.

    cp .env.example .env   # fill in the API key
    make run               # http://localhost:8080
    make check             # gofmt, golangci-lint, go test -race

| Variable | Meaning |
| --- | --- |
| `TWELVEDATA_API_KEY` | API key. Without it only `EVAL:` symbols work. |
| `PORT`, `DATABASE_PATH` | Default to `8080` and `data/engine.db` |

`alert-engine serve` runs the engine. `alert-engine supervise` runs it as a child process and starts it again when it
dies; the container uses that, because Linux ignores `kill -9` sent to a container's main process from inside.

## Levels

| Level | State | How it was checked |
| --- | --- | --- |
| 1 Daily data | done | public evals |
| 2 Stream | done | public evals, `evals/run_tick_evals.py` |
| 3 Restart | done | public evals and `run_tick_evals.py` across `kill -9` |
| 4 Indicators on the stream | done | `evals/check_live_indicators.py` compares live values with the API; unit test on recorded API values |
| 5 Scale | done up to 5000 rules | `evals/load_test.py`, `evals/loadgen` |
| 6 Fundamentals | done | public evals |
| 7 Credit limit | done | `evals/credit_test.py`, a fake API with a 610-credit limit |
| 8 News and earnings | done | unit tests with a fake API, and real press releases on the live server |
| 9 UI | done | at `/` |

## How it works

    WebSocket ----\
                   >-- Engine.Apply --> lane of the symbol: close candles, update indicators, check its rules
    /eval/ticks --/                     then one transaction saves ticks, candles, rule states and alerts

    daily worker --> closed daily candles, fundamentals, news --\
    backtest ----------------------------------------------------> Dataset.Run

Both sides end in the same `rule.Condition.Eval`. A new operator is one line in `app/rule/condition.go`. A new operand is
a parser in `app/rule/operand.go` plus the place that supplies its value.

**How rules are found for a tick.** The engine has a map from symbol to a *lane*, which holds that symbol's rules, last
price, candles and indicators. A tick locks its own lane and checks only the rules in it. An indicator that many rules use is
computed once. Lanes without rules are dropped from memory, and candle histories are capped.

**How duplicate alerts are prevented.** For each rule and symbol the engine keeps whether the condition held at the last
check, and fires only when that turns from false to true. The alert and the new state are written in one SQLite
transaction, so a crash leaves either both or neither. If a write fails, the lane's memory is thrown away and read back from
the database. After a gap in the stream, rules whose indicators miss candles wait for `/time_series` instead of seeing a
false condition, which would make them fire again. News alerts have a unique key per rule, symbol and item.

**What happens under load.** Live ticks wait in 8 queues, and a symbol always uses the same one, which keeps its ticks in order.
Whatever has queued up, at most 4096 ticks, is saved in one transaction, so under load commits get bigger, not more. Every
tick is still checked. If the database takes no writes, the batch is tried again for a minute. If a queue stays full for 5
seconds, the tick is dropped, counted and logged. `GET /stats` shows the queues, batch sizes, latencies and dropped ticks.

**How credits are spent.** One client makes every REST call and counts credits per clock minute, up to 600 of the 610. It
corrects its count from the `api-credits-used` header, so a restart in the middle of a minute is safe. Scheduled work leaves a
fifth of each minute to backtests and warm-ups. After a 429 nothing is sent until the next minute.

- Daily rules: one request per symbol per day gives the closes, and `sma`, `ema`, `rsi`, `macd`, `bbands` and `roc` are computed
  from them. Other indicators cost one more request per symbol and parameter set.
- Fundamentals: one request per symbol and endpoint, kept for 20 hours.
- News: one request per symbol every 15 minutes.
- Warm-up: one request per symbol and interval, shared by all rules. `EVAL:` symbols cost nothing.

Responses are cached in the database, so restarts do not spend the credits again.

## Choices where the brief is open

- A rule is daily if it uses `1day`, `field` or `news`; otherwise it runs on the stream. Mixing daily operands with stream
  intervals gets `400`. A rule on price alone runs on the stream, and its backtest uses daily closes.
- Stream intervals: `1min`, `5min`, `15min`, `30min`, `1h`. Hourly candles start on the hour in UTC, which fits forex and crypto.
- Indicators with several values take `"output"`, for example `{"name": "bbands", "output": "lower_band", ...}`. The default is the
  first one the API lists: `macd`, `upper_band`.
- A new daily rule is checked on the latest closed candle right away, like a stream rule on its first tick.
- News rules are `{"news": {}}`, alone or inside `all` with other daily conditions. An item is fresh for 24 hours.
- The timestamp of a live price is the minute it belongs to, so it only decides the candle. `triggered_at` is the moment the price
  arrived, and `detected_at - triggered_at` is the engine's latency. `EVAL:` ticks have exact times, which are used for both.
- A live price for an older minute than the latest one corrects the close of that minute's candle. Indicators are computed again,
  but no rule is checked, because it is not the current price, and the changed value does not count as a crossing.
- An interval without ticks has no candle, for real and `EVAL:` symbols alike. The API leaves such candles out too.
- The stream sends about one price a second, while the API's candles include every trade. Closes of live candles can therefore
  differ slightly from the API's. On the same candles the indicators are equal.

## Checks

    python3 evals/run_evals.py --cases evals/public_cases.json --url $URL
    python3 evals/run_own_evals.py                      # random daily rules, validation, fundamentals, news, kill -9; fake API, no credits
    python3 evals/run_tick_evals.py --url $URL          # exact alerts against an independent reference
    python3 evals/load_test.py --url $URL               # 5000 rules, 100000 ticks, exact alert count
    go build -o alert-engine . && go run ./evals/loadgen               # floods a local engine, checks every alert; see -help
    go run ./evals/loadgen -kills 3                     # the same across kill -9; -mode live floods the WebSocket path
    TWELVEDATA_API_KEY=... python3 evals/check_live_indicators.py --url $URL
    python3 evals/credit_test.py --engine ./alert-engine               # takes a few minutes
