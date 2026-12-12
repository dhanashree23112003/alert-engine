#!/usr/bin/env python3
"""Our own hidden-style evals: what the public cases and run_tick_evals.py leave out. Standard library only, Python 3.9+.

  python3 evals/run_own_evals.py                        # builds the engine and runs it against a fake API: no key, no credits
  python3 evals/run_own_evals.py --seed 7 --rules 500   # other random daily rules
  python3 evals/run_own_evals.py --url http://...       # a running engine, daily rules on the real candles in public_candles.json

Expected alerts come from a reference written separately from the engine. It recomputes each value from all closes.
"""
import argparse
import json
import os
import random
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from run_tick_evals import indicator

HERE = os.path.dirname(os.path.abspath(__file__))
DAYS = 30
PRICE = {"price": {}}
results = Counter()


def check(name, ok, detail=""):
    results[bool(ok)] += 1
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f": {detail}" if detail and not ok else ""))


def cmp(left, op, right):
    return {"left": left, "op": op, "right": right}


def value(v):
    return {"value": v}


def ind(name, interval="1day", **params):
    return {"indicator": dict(name=name, interval=interval, **params)}


def field(path):
    return {"field": path}


def iso(t):
    return t.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Engine:
    def __init__(self, url):
        self.url, self.tag = url.rstrip("/"), secrets.token_hex(4)

    def call(self, method, path, body=None, raw=None):
        data = raw.encode() if raw is not None else None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.url + path, data, {"Content-Type": "application/json"}, method=method)
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                status, text = r.status, r.read()
        except urllib.error.HTTPError as e:
            status, text = e.code, e.read()
        try:
            return status, json.loads(text or b"null")
        except ValueError:
            return status, text.decode(errors="replace")

    def user(self, name):
        return f"own-{self.tag}-{name}"

    def create(self, user, condition, symbols):
        status, body = self.call("POST", f"/users/{user}/rules", {"name": "own", "symbols": symbols, "condition": condition})
        if status != 201:
            raise RuntimeError(f"rule refused: {status} {body} {json.dumps(condition)}")
        return body["rule_id"]

    def alerts(self, user, since=None):
        query = "?" + urllib.parse.urlencode({"since": since}) if since else ""
        return self.call("GET", f"/users/{user}/alerts{query}")[1]["alerts"]

    def ticks(self, *ticks):
        return self.call("POST", "/eval/ticks", {"ticks": [{"symbol": s, "price": p, "timestamp": t} for s, p, t in ticks]})


# ---- reference ----

class Market:
    """Values of one symbol on its closed daily candles."""

    def __init__(self, symbol, dates, closes, fundamentals=None, columns=None):
        self.symbol, self.dates, self.closes = symbol, dates, closes
        self.fundamentals, self.columns, self.cache = fundamentals or {}, columns, {}

    def at(self, operand, i):
        if "value" in operand:
            return operand["value"]
        if "price" in operand:
            return self.closes[i]
        if "field" in operand:
            return self.lookup(operand["field"])
        key = json.dumps(operand, sort_keys=True), i
        if key not in self.cache:
            p = operand["indicator"]
            if self.columns:
                v = self.columns[p["name"]][i]
            else:
                v = indicator(p, self.closes[:i + 1])
            self.cache[key] = None if v is None else round(v, 9)
        return self.cache[key]

    def lookup(self, path):
        endpoint, *steps = path.split(".")
        node = self.fundamentals.get(endpoint)
        for step in steps:
            try:
                node = node[int(step)] if isinstance(node, list) else node[step]
            except (KeyError, IndexError, ValueError, TypeError):
                return None
        return node if isinstance(node, (int, float)) and not isinstance(node, bool) else None

    def holds(self, c, i):
        if "all" in c:
            return all(self.holds(x, i) for x in c["all"])
        if "any" in c:
            return any(self.holds(x, i) for x in c["any"])
        left, right, op = self.at(c["left"], i), self.at(c["right"], i), c["op"]
        if left is None or right is None:
            return False
        if op in ("crosses_above", "crosses_below"):
            before, other = self.at(c["left"], i - 1), self.at(c["right"], i - 1)
            if before is None or other is None:
                return False
            return before <= other and left > right if op == "crosses_above" else before >= other and left < right
        return {"gt": left > right, "gte": left >= right, "lt": left < right, "lte": left <= right}[op]

    def firings(self, condition, days=DAYS):
        """Dates of the firings, or None if they depend on how the day before the window is treated."""
        first = len(self.dates) - days
        held = [self.holds(condition, i) for i in range(first - 1, len(self.dates))]
        if held[0] and held[1]:
            return None
        return [self.dates[first + i] for i, (a, b) in enumerate(zip(held, held[1:])) if b and not a]


# ---- fake Twelve Data API ----

EARNINGS = {
    "AAA": [{"date": "2026-11-02", "eps_estimate": 1.98, "eps_actual": 2.1, "surprise_prc": 6.06},
            {"date": "2026-07-30", "eps_estimate": 1.89, "eps_actual": 1.8, "surprise_prc": -4.76}],
    "BBB": [{"date": "2026-12-30", "eps_estimate": 4.72, "eps_actual": None, "surprise_prc": None},
            {"date": "2026-10-28", "eps_estimate": 4.24, "eps_actual": 4.74, "surprise_prc": 11.79}],
}


def closes_for(symbol, count):
    """A random walk in steps that often repeat a price, so that equality matters."""
    rng, price, out = random.Random(symbol), 100.0, []
    for _ in range(count):
        price = round(max(20, price + rng.choice([-3, -2, -1, -0.5, 0, 0, 0.5, 1, 2, 3])), 2)
        out.append(price)
    return out


def fake_markets():
    # The exchange's date can be a day behind UTC. Starting two days back leaves only candles that are surely closed.
    today = datetime.now(timezone.utc).date()
    markets = {}
    for symbol in ("AAA", "BBB", "ETF", "COIN/USD", "FX/USD"):
        day, dates = today - timedelta(days=1 if "/" in symbol else 2), []
        while len(dates) < 1000:
            if "/" in symbol or day.weekday() < 5:
                dates.append(str(day))
            day -= timedelta(days=1)
        fundamentals = {}
        if symbol in EARNINGS:
            fundamentals = {"earnings": {"earnings": EARNINGS[symbol]},
                            "statistics": {"valuations_metrics": {"trailing_pe": 31.5 if symbol == "AAA" else 12.25}}}
        markets[symbol] = Market(symbol, dates[::-1], closes_for(symbol, 1000), fundamentals)
    return markets


class FakeAPI(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, markets):
        super().__init__(("127.0.0.1", 0), Handler)
        now = datetime.now(timezone.utc)
        self.markets, self.calls = markets, Counter()
        self.news = [{"id": "fresh-1", "datetime": iso(now - timedelta(hours=1)), "title": "One"},
                     {"id": "fresh-2", "datetime": iso(now - timedelta(hours=2)), "title": "Two"},
                     {"id": "stale", "datetime": iso(now - timedelta(days=3)), "title": "Old"}]
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def answer(self, endpoint, query):
        symbol = query.get("symbol", "")
        self.calls[endpoint, symbol] += 1
        market = self.markets.get(symbol)
        if market and endpoint == "time_series":
            rows = [{"datetime": d, "close": str(c)} for d, c in zip(market.dates, market.closes)]
            meta = {"symbol": symbol}
            if "/" in symbol:
                # Today's candle is still open. Its price would set off most rules if the engine used it.
                rows.append({"datetime": str(date.fromisoformat(market.dates[-1]) + timedelta(days=1)), "close": "100000"})
            else:
                meta["exchange_timezone"] = "America/New_York"
            return {"meta": meta, "status": "ok", "values": rows[-int(query["outputsize"]):][::-1]}
        if market and endpoint == "press_releases":
            return {"press_releases": self.news if symbol == "AAA" else []}
        if market and endpoint in market.fundamentals:
            return market.fundamentals[endpoint]
        return {"code": 404, "status": "error", "message": f"no {endpoint} for {symbol}"}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        body = json.dumps(self.server.answer(url.path[1:], dict(urllib.parse.parse_qsl(url.query)))).encode()
        self.send_response(200)  # the real API also reports some errors with status 200
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


class Process:
    """The engine as a child process, on its own port and an empty database."""

    def __init__(self, binary, api):
        self.binary, self.folder = binary, tempfile.mkdtemp(prefix="own-evals-")
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        self.env = dict(os.environ, PORT=str(port), DATABASE_PATH=os.path.join(self.folder, "engine.db"), TWELVEDATA_API_KEY="fake",
                        TWELVEDATA_REST_URL=f"http://127.0.0.1:{api.server_port}", TWELVEDATA_STREAM_URL="ws://127.0.0.1:1")
        self.start()

    def start(self):
        with open(os.path.join(self.folder, "engine.log"), "a") as log:
            self.child = subprocess.Popen([self.binary, "serve"], env=self.env, stdout=log, stderr=log)
        for _ in range(100):
            try:
                urllib.request.urlopen(self.url + "/health", timeout=1).close()
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError(f"the engine did not start, see {self.folder}/engine.log")

    def kill(self):
        self.child.send_signal(signal.SIGKILL)
        self.child.wait()


# ---- sections ----

def run_validation(e):
    print("\nValidation: 400, and the reason names what to fix")
    ok = cmp(PRICE, "gt", value(1))
    rsi = ind("rsi", "5min", time_period=14)
    bad = [  # name, condition, words the reason must contain
        ("no condition", None, "condition"),
        ("empty condition", {}, "condition"),
        ("condition is an array", [ok], "condition"),
        ("empty all", {"all": []}, "all"),
        ("all is an object", {"all": ok}, "all"),
        ("all next to any", {"all": [ok], "any": [ok]}, "all"),
        ("deep error has its place", {"all": [ok, {"any": [ok, cmp(PRICE, "above", value(1))]}]}, "all[1].any[1].op"),
        ("no op", {"left": PRICE, "right": value(1)}, "op"),
        ("no left", {"op": "gt", "right": value(1)}, "left"),
        ("operator in capitals", cmp(PRICE, "GT", value(1)), "op"),
        ("value as text", cmp(PRICE, "gt", value("1")), "value"),
        ("value is null", cmp(PRICE, "gt", value(None)), "value"),
        ("two operands on one side", cmp(dict(PRICE, value=1), "gt", value(1)), "left"),
        ("unknown indicator", cmp(ind("vibes", "5min"), "gt", value(1)), "vibes"),
        ("indicator without interval", cmp({"indicator": {"name": "rsi"}}, "gt", value(1)), "interval"),
        ("unsupported interval on the right", cmp(PRICE, "gt", ind("sma", "7min", time_period=5)), "7min"),
        ("time_period 0", cmp(ind("sma", "5min", time_period=0), "gt", value(1)), "time_period"),
        ("time_period 2.5", cmp(ind("sma", "5min", time_period=2.5), "gt", value(1)), "time_period"),
        ("time_period as text", cmp(ind("sma", "5min", time_period="5"), "gt", value(1)), "time_period"),
        ("unknown indicator parameter", cmp(ind("sma", "5min", period=5), "gt", value(1)), "period"),
        ("field without a path", cmp(field("earnings"), "gt", value(1)), "field"),
        ("field of an unknown endpoint", cmp(field("vibes.today"), "gt", value(1)), "vibes"),
        ("field is a number", cmp(field(5), "gt", value(1)), "field"),
    ]
    good = [
        ("value against value", cmp(value(2), "gt", value(1))),
        ("negative and exponent values", cmp(PRICE, "gt", value(-1e-5))),
        ("indicator against indicator", cmp(ind("ema", "1min", time_period=9), "crosses_above", ind("sma", "1h", time_period=21))),
        ("stream rule on every interval", {"all": [cmp(rsi, "lt", value(90)), cmp(ind("roc", "1h", time_period=3), "gt", value(0))]}),
    ]
    deep = ok
    for i in range(60):
        deep = {"all" if i % 2 else "any": [deep]}
    good.append(("60 levels of nesting", deep))

    user, symbol = e.user("validation"), f"EVAL:{e.tag}-validation"

    def refused(name, status, body, word):
        reason = body.get("error") if isinstance(body, dict) else None
        check(name, status == 400 and isinstance(reason, str) and word in reason, f"{status} {body}")

    for name, condition, word in bad:
        rule = {"name": name, "symbols": [symbol]}
        if condition is not None:
            rule["condition"] = condition
        refused(name, *e.call("POST", f"/users/{user}/rules", rule), word)
    for name, symbols in {"symbols missing": None, "symbols is text": symbol, "symbol is empty": [""], "symbol is a number": [5]}.items():
        refused(name, *e.call("POST", f"/users/{user}/rules", {"symbols": symbols, "condition": ok}), "symbols")
    for name, raw in {"empty body": "", "body is an array": "[]", "text after the JSON": json.dumps({"symbols": [symbol], "condition": ok}) + "x"}.items():
        refused(name, *e.call("POST", f"/users/{user}/rules", raw=raw), "body")
    check("no refused rule was saved", e.call("GET", f"/users/{user}/rules")[1] == {"rules": []})
    for name, condition in good:
        status, body = e.call("POST", f"/users/{user}/rules", {"name": name, "symbols": [symbol], "condition": condition})
        check("accepted: " + name, status == 201 and body.get("rule_id"), f"{status} {body}")


def run_contract(e):
    print("\nAPI contract")
    owner, other, symbol = e.user("owner"), e.user("other"), f"EVAL:{e.tag}-contract"
    condition = {"any": [cmp(PRICE, "gt", value(10)), {"all": [cmp(value(5), "gte", PRICE)]}]}
    rule_id = e.create(owner, condition, [symbol])
    rule = e.call("GET", f"/users/{owner}/rules")[1]["rules"][0]
    check("list returns the rule as it was sent",
          [rule.get(k) for k in ("rule_id", "name", "symbols", "condition")] == [rule_id, "own", [symbol], condition], rule)
    status, body = e.call("DELETE", f"/users/{other}/rules/{rule_id}")
    check("another user cannot delete it", status == 404 and "error" in body, f"{status} {body}")
    status, body = e.call("GET", f"/users/{other}/rules/{rule_id}/backtest?days=30")
    check("another user cannot backtest it", status == 404 and "error" in body, f"{status} {body}")
    for days in ("0", "-1", "x", "1.5"):
        status, body = e.call("GET", f"/users/{owner}/rules/{rule_id}/backtest?days={days}")
        check(f"days={days} is refused", status == 400 and "days" in str(body), f"{status} {body}")
    status, body = e.call("GET", f"/users/{owner}/alerts?since=yesterday")
    check("a bad since is refused", status == 400 and "since" in str(body), f"{status} {body}")

    for price, second in ((11, 1), (7, 2), (4, 3), (7, 4), (12, 5)):
        e.ticks((symbol, price, f"2026-12-12T10:00:0{second}Z"))
        time.sleep(0.005)  # so that detected_at differs
    alerts = e.alerts(owner)
    check("alerts come oldest first, at the times of their ticks",
          [a["triggered_at"] for a in alerts] == [f"2026-12-12T10:00:0{s}.000Z" for s in (1, 3, 5)], alerts)
    check("alert IDs are unique", len({a["alert_id"] for a in alerts}) == 3)
    if len(alerts) == 3:
        check("since includes its own moment", e.alerts(owner, alerts[1]["detected_at"]) == alerts[1:])
        moment = datetime.fromisoformat(alerts[1]["detected_at"].replace("Z", "+00:00")).astimezone(timezone(timedelta(hours=4)))
        check("since works in another time zone", e.alerts(owner, moment.isoformat()) == alerts[1:])
    check("since in the future returns an empty list", e.alerts(owner, "2100-01-01T00:00:00Z") == [])
    check("another user sees no alerts", e.alerts(other) == [])
    status, _ = e.call("DELETE", f"/users/{owner}/rules/{rule_id}")
    e.ticks((symbol, 7, "2026-12-12T10:00:06Z"), (symbol, 12, "2026-12-12T10:00:07Z"))
    check("a deleted rule stops firing", status < 300 and len(e.alerts(owner)) in (0, 3), status)
    status, body = e.call("GET", "/openapi.json")
    check("there is an OpenAPI description", status == 200 and isinstance(body, dict) and "/eval/ticks" in body.get("paths", {}), status)


def run_ticks(e):
    print("\nTick edge cases")
    user, a, b = e.user("ticks"), f"EVAL:{e.tag}-a", f"EVAL:{e.tag}-b"
    start = datetime(2026, 12, 12, 10, tzinfo=timezone.utc)

    def at(seconds):
        return iso(start + timedelta(seconds=seconds))

    def fired(rule_id):
        return [(x["symbol"], x["triggered_at"]) for x in e.alerts(user) if x["rule_id"] == rule_id]

    above = e.create(user, cmp(PRICE, "crosses_above", value(100)), [a, b])
    below = e.create(user, cmp(PRICE, "crosses_below", value(100)), [a])
    level = e.create(user, cmp(PRICE, "gte", value(100)), [a])
    status, body = e.ticks((a, 101, at(0)), (b, 99, at(0)), (a, 100, at(1)), (a, 100, at(2)), (a, 101, at(3)), (b, 100, at(4)),
                           (a, 100, at(5)), (a, 99, at(6)), (b, 100.01, at(7)), (a, 100, at(8)))
    check("ticks are accepted without a token", status == 200 and body == {"accepted": 10}, f"{status} {body}")
    check("crossing starts from equal, not on the first tick, each symbol by itself", fired(above) == [(a, at(3)), (b, at(7))], fired(above))
    check("crossing below from equal", fired(below) == [(a, at(6))], fired(below))
    check("gte holds through equal and fires again after false", fired(level) == [(a, at(0)), (a, at(8))], fired(level))

    late = e.create(user, cmp(PRICE, "gt", value(50)), [a])
    crossing = e.create(user, cmp(PRICE, "crosses_above", value(100)), [a])
    e.ticks((a, 102, at(9)))
    check("a rule created while true fires on the next tick", fired(late) == [(a, at(9))], fired(late))
    check("a new rule knows the tick before it", fired(crossing) == [(a, at(9))], fired(crossing))

    status, body = e.ticks((a, 90, at(9)), (a, 103, at(9)))
    check("equal timestamps are accepted and checked in order", status == 200 and fired(late) == [(a, at(9))]
          and fired(crossing) == [(a, at(9))] * 2, f"{status} {fired(crossing)}")
    status, body = e.ticks((b, 1, at(20)), (a, 1, at(8)))
    check("a late tick is refused and named", status == 400 and "ticks[1]" in str(body), f"{status} {body}")
    check("the symbol before it in the refused request did not move", e.ticks((b, 100.02, at(10)))[0] == 200 and len(fired(above)) == 4, fired(above))
    check("no ticks is fine", e.ticks() == (200, {"accepted": 0}))
    status, _ = e.ticks((a, 1, "2026-12-12T14:00:11+04:00"))
    e.ticks((a, 101, at(12)))
    check("a timestamp in another time zone", status == 200 and fired(crossing)[-1] == (a, at(12)), fired(crossing))

    # Closes of the 1min candles are 10, 20, 30: the gap makes no candle, and the tick that closes one is not part of it.
    c = f"EVAL:{e.tag}-c"
    average = e.create(user, cmp(ind("sma", "1min", time_period=3), "gte", value(20)), [c])
    e.ticks((c, 99, at(1)), (c, 10, at(59.999)), (c, 20, at(60)), (c, 5, at(600)), (c, 30, at(601)))
    early = fired(average)
    e.ticks((c, 1, at(660)))
    check("candles close on the minute and gaps add none", early == [] and fired(average) == [(c, at(660))], f"{early} {fired(average)}")


def random_condition(rng, markets, comparisons, depth):
    if depth and rng.random() < 0.65:
        return {rng.choice(["all", "any"]): [random_condition(rng, markets, comparisons, depth - 1) for _ in range(rng.randint(1, 3))]}
    return comparisons(rng, rng.choice(markets))


def fake_comparison(rng, market):
    def daily():
        return rng.choice([
            lambda: PRICE,
            lambda: ind("sma", time_period=rng.choice([1, 5, 20, 50])),
            lambda: ind("ema", time_period=rng.choice([5, 12, 26])),
            lambda: ind("bbands", time_period=rng.choice([5, 20]), sd=rng.choice([1, 2]), output=rng.choice(["upper_band", "middle_band", "lower_band"])),
        ])()
    op = rng.choice(["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"])
    kind = rng.random()
    if kind < 0.3:
        return cmp(daily(), op, daily())
    if kind < 0.55:
        # A price that occurs in the window, so that gt and gte differ.
        sides = [PRICE, value(rng.choice(market.closes[-DAYS:]))]
        rng.shuffle(sides)
        return cmp(sides[0], op, sides[1])
    if kind < 0.7:
        return cmp(ind("rsi", time_period=rng.choice([5, 14])), op, value(rng.choice([30, 40, 50, 60, 70])))
    if kind < 0.8:
        return cmp(ind("roc", time_period=rng.choice([1, 10])), op, value(rng.choice([-2, 0, 2])))
    if kind < 0.9:
        return cmp(ind("macd", output=rng.choice(["macd", "macd_hist"])), op, rng.choice([value(0), ind("macd", output="macd_signal")]))
    return cmp(field(rng.choice(["earnings.earnings.0.surprise_prc", "earnings.earnings.1.surprise_prc", "statistics.valuations_metrics.trailing_pe"])),
               op, rng.choice([value(5), value(20), daily()]))


def real_comparison(rng, market):
    name, left = rng.choice([("close", PRICE), ("rsi", ind("rsi", time_period=14)), ("sma", ind("sma", time_period=20))])
    op = rng.choice(["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"])
    if name == "close" and rng.random() < 0.4:
        return cmp(PRICE, op, ind("sma", time_period=20))
    # Halfway between two values of the window, so that rounding in the file cannot change the result.
    values = sorted(set((market.closes if name == "close" else market.columns[name])[-DAYS:]))
    i = max(rng.sample(range(len(values) - 1), 5), key=lambda k: values[k + 1] - values[k])
    return cmp(left, op, value(round((values[i] + values[i + 1]) / 2, 6)))


def run_daily(e, markets, comparisons, count, seed):
    print(f"\nRandom daily rules: {count} rules, seed {seed}, all operators, up to 4 levels deep")
    rng, user = random.Random(seed), e.user("daily")
    wrong = tried = fired = 0
    while tried < count:
        condition = random_condition(rng, markets, comparisons, 4)
        chosen = rng.sample(markets, rng.randint(1, min(3, len(markets))))
        days = DAYS if comparisons is real_comparison else rng.choice([1, 10, 30, 60])
        expected = {m.symbol: m.firings(condition, days) for m in chosen}
        if None in expected.values():
            continue  # the brief does not say what the first day does when the rule already held before it
        if not any(expected.values()) and rng.random() < 0.8:
            continue  # most of the rules should fire
        tried += 1
        want = Counter((s, d) for s, dates in expected.items() for d in dates)
        fired += sum(want.values())
        # These rules stay daily, so a running engine does not have to subscribe to their symbols.
        condition = {"all": [condition, cmp(ind("sma", time_period=20), "gt", value(0))]}
        rule_id = e.create(user, condition, [m.symbol for m in chosen])
        status, body = e.call("GET", f"/users/{user}/rules/{rule_id}/backtest?days={days}")
        e.call("DELETE", f"/users/{user}/rules/{rule_id}")
        got = Counter((a["symbol"], a["triggered_at"]) for a in body.get("alerts", []))
        if status != 200 or got != want:
            wrong += 1
            if wrong <= 3:
                print(f"         {json.dumps(condition)}\n         days={days} status={status} missing={dict(want - got)} extra={dict(got - want)}")
    check(f"backtests match the reference ({fired} alerts expected)", not wrong, f"{wrong} of {count} rules are wrong")


def backtest(e, user, condition, symbols, days=DAYS):
    rule_id = e.create(user, condition, symbols)
    answer = e.call("GET", f"/users/{user}/rules/{rule_id}/backtest?days={days}")
    e.call("DELETE", f"/users/{user}/rules/{rule_id}")
    return answer


def run_fundamentals(e, markets):
    print("\nFundamentals")
    user = e.user("fundamentals")
    # The gate alone would hold on the day before the window too. A crossing next to it shows whether the gate is open.
    crossing = cmp(PRICE, "crosses_above", ind("sma", time_period=5))
    dates = {s: markets[s].firings(crossing) for s in ("AAA", "BBB", "ETF")}
    surprise = "earnings.earnings.{}.surprise_prc"
    for name, gate, symbol, opens in [
        ("the first report", cmp(field(surprise.format(0)), "gt", value(6)), "AAA", True),
        ("the second report, negative", cmp(field(surprise.format(1)), "lt", value(0)), "AAA", True),
        ("null is missing: gt", cmp(field(surprise.format(0)), "gt", value(-1e9)), "BBB", False),
        ("null is missing: lt", cmp(field(surprise.format(0)), "lt", value(1e9)), "BBB", False),
        ("index past the end", cmp(field(surprise.format(9)), "gt", value(-1e9)), "AAA", False),
        ("misspelled path", cmp(field("earnings.earnings.0.surprise"), "gt", value(-1e9)), "AAA", False),
        ("a date is not a number", cmp(field("earnings.earnings.0.date"), "gt", value(0)), "AAA", False),
        ("ETF without earnings: gt", cmp(field(surprise.format(0)), "gt", value(-1e9)), "ETF", False),
        ("ETF without earnings: lt", cmp(value(-1e9), "lt", field(surprise.format(0))), "ETF", False),
        ("missing field does not close any", {"any": [cmp(field(surprise.format(0)), "gt", value(0)), cmp(PRICE, "gt", value(0))]}, "ETF", True),
        ("field against field", cmp(field("earnings.earnings.0.eps_actual"), "gt", field("earnings.earnings.0.eps_estimate")), "AAA", True),
        ("a constant field never crosses", cmp(field(surprise.format(0)), "crosses_above", value(5)), "AAA", False),
        ("nested path", cmp(field("statistics.valuations_metrics.trailing_pe"), "lte", value(12.25)), "BBB", True),
    ]:
        status, body = backtest(e, user, {"all": [gate, crossing]}, [symbol])
        got = [a["triggered_at"] for a in body.get("alerts", [])]
        check(name, status == 200 and got == (dates[symbol] if opens else []), f"{status} {got}")
    status, body = backtest(e, user, cmp(ind("sma", time_period=5), "gt", value(0)), ["NOPE"])
    check("a symbol the API does not know is named in a 400", status == 400 and "NOPE" in str(body), f"{status} {body}")


def run_daily_alerts(e, markets, api, process):
    print("\nDaily and news alerts, and kill -9")
    user = e.user("live")
    yes, no = cmp(ind("sma", time_period=5), "gt", value(0)), cmp(ind("sma", time_period=5), "lt", value(0))
    rules = {
        "a true daily rule": (e.create(user, yes, ["AAA", "COIN/USD"]),
                              sorted((s, markets[s].dates[-1] + "T00:00:00.000Z") for s in ("AAA", "COIN/USD"))),
        "a false daily rule": (e.create(user, no, ["AAA"]), []),
        "a news rule, once per fresh item": (e.create(user, {"news": {}}, ["AAA", "BBB"]), sorted(("AAA", n["datetime"]) for n in api.news[:2])),
        "a news rule whose other condition is false": (e.create(user, {"all": [{"news": {}}, no]}, ["AAA"]), []),
    }
    tick_symbol = f"EVAL:{e.tag}-restart"
    high = e.create(user, cmp(PRICE, "gt", value(10)), [tick_symbol])
    e.ticks((tick_symbol, 11, "2026-12-12T10:00:00Z"))
    total = 1 + sum(len(want) for _, want in rules.values())

    def verify(when):
        alerts = e.alerts(user)
        for name, (rule_id, want) in rules.items():
            got = sorted((a["symbol"], a["triggered_at"]) for a in alerts if a["rule_id"] == rule_id)
            check(f"{name}, {when}", got == want, f"expected {want}, got {got}")
        return alerts

    deadline = time.time() + 20
    while len(e.alerts(user)) < total and time.time() < deadline:
        time.sleep(0.2)
    time.sleep(2)  # anything extra shows up here
    before = verify("before")

    spent = api.calls.copy()
    process.kill()
    process.start()
    time.sleep(7)  # the worker looks for due rules at least every 5 s
    check("alerts are the same after the restart", verify("after") == before)
    check("the restart spent no credits again", api.calls == spent, dict(api.calls - spent))
    e.ticks((tick_symbol, 12, "2026-12-12T10:00:01Z"))
    held = len([a for a in e.alerts(user) if a["rule_id"] == high])
    e.ticks((tick_symbol, 9, "2026-12-12T10:00:02Z"), (tick_symbol, 12, "2026-12-12T10:00:03Z"))
    again = len([a for a in e.alerts(user) if a["rule_id"] == high])
    check("a tick rule that held does not repeat, then fires again after false", (held, again) == (1, 2), (held, again))
    status, body = e.ticks((tick_symbol, 9, "2026-12-12T10:00:00Z"))
    check("the last tick time survives", status == 400, f"{status} {body}")


def real_markets():
    data = json.load(open(os.path.join(HERE, "public_candles.json")))
    today = datetime.now(timezone.utc).date()
    out = []
    for symbol, rows in data["candles"].items():
        last = date.fromisoformat(rows[-1]["date"])
        stale = today > last + timedelta(days=1 if "/" in symbol else 2)  # the last stock candle is a Friday's
        if stale:
            print(f"  [SKIP] {symbol}: a newer candle than {last} may have closed")
            continue
        out.append(Market(symbol, [r["date"] for r in rows], [r["close"] for r in rows],
                          columns={"rsi": [r["rsi_14"] for r in rows], "sma": [r["sma_20"] for r in rows]}))
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", help="check a running engine instead of starting one")
    ap.add_argument("--engine", help="binary to run; by default the current code is built")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--rules", type=int, default=200, help="number of random daily rules")
    a = ap.parse_args()

    if a.url:
        e = Engine(a.url)
        run_validation(e)
        run_contract(e)
        run_ticks(e)
        markets = real_markets()
        if markets:
            run_daily(e, markets, real_comparison, a.rules, a.seed)
    else:
        binary = a.engine and os.path.abspath(a.engine)
        if not binary:
            binary = os.path.join(tempfile.mkdtemp(prefix="own-evals-"), "alert-engine")
            subprocess.run(["go", "build", "-o", binary, "."], cwd=os.path.dirname(HERE), check=True)
        markets = fake_markets()
        api = FakeAPI(markets)
        process = Process(binary, api)
        try:
            e = Engine(process.url)
            run_validation(e)
            run_contract(e)
            run_ticks(e)
            run_daily(e, list(markets.values()), fake_comparison, a.rules, a.seed)
            run_fundamentals(e, markets)
            run_daily_alerts(e, markets, api, process)
        finally:
            process.kill()
    print(f"\n{results[True]} passed, {results[False]} failed")
    sys.exit(1 if results[False] else 0)


if __name__ == "__main__":
    main()
