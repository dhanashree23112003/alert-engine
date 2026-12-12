#!/usr/bin/env python3
"""Checks POST /eval/ticks against an independent reference. Standard library only.

  EVAL_TOKEN=... python3 run_tick_evals.py --url https://your-engine.example.com --save-state ticks.json
  # kill -9 the engine, then:
  EVAL_TOKEN=... python3 run_tick_evals.py --url ... --after-restart ticks.json

The reference recomputes every indicator from scratch from all closes, unlike the engine, which updates them.
"""
import argparse
import json
import math
import os
import random
import secrets
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timedelta, timezone

SECONDS = {"1min": 60, "5min": 300, "1h": 3600}
TOKEN = os.environ.get("EVAL_TOKEN", "")
failures = 0


def check(name, ok, detail=""):
    global failures
    failures += not ok
    print(f"  [{'PASS' if ok else 'FAIL'}] {name} {detail}".rstrip())


def http(method, url, body=None, token=None):
    req = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode())
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


# ---- reference ----

def sma(c, n):
    return sum(c[-n:]) / n if len(c) >= n else None


def ema_series(c, n):
    if len(c) < n:
        return []
    out = [sum(c[:n]) / n]
    for x in c[n:]:
        out.append(out[-1] + (x - out[-1]) * 2 / (n + 1))
    return out


def indicator(p, c):
    name, n = p["name"], p.get("time_period")
    if name == "sma":
        return sma(c, n)
    if name == "ema":
        return (ema_series(c, n) or [None])[-1]
    if name == "roc":
        return (c[-1] / c[-1 - n] - 1) * 100 if len(c) > n else None
    if name == "rsi":
        if len(c) <= n:
            return None
        d = [b - a for a, b in zip(c, c[1:])]
        up, down = sum(max(x, 0) for x in d[:n]) / n, sum(max(-x, 0) for x in d[:n]) / n
        for x in d[n:]:
            up, down = (up * (n - 1) + max(x, 0)) / n, (down * (n - 1) + max(-x, 0)) / n
        return 100 * up / (up + down) if up + down else 0
    if name == "bbands":
        if len(c) < n:
            return None
        m = sma(c, n)
        dev = p.get("sd", 2) * math.sqrt(sum((x - m) ** 2 for x in c[-n:]) / n)
        return {"upper_band": m + dev, "middle_band": m, "lower_band": m - dev}[p.get("output", "upper_band")]
    if name == "macd":
        fast, slow, signal = p.get("fast_period", 12), p.get("slow_period", 26), p.get("signal_period", 9)
        if len(c) < slow:
            return None
        s, f = ema_series(c, slow), ema_series(c[slow - fast:], fast)
        line = [a - b for a, b in zip(f, s)]
        sig = (ema_series(line, signal) or [None])[-1]
        return {"macd": line[-1], "macd_signal": sig, "macd_hist": None if sig is None else line[-1] - sig}[p.get("output", "macd")]


def expected(rule, ticks):
    """Times at which the rule fires on one symbol's ticks."""
    closes = {i: [] for i in SECONDS}
    last, cache, active, out, prev_values = None, {}, False, [], {}

    def value(o, price):
        if "value" in o:
            return o["value"]
        if "price" in o:
            return price
        p = o["indicator"]
        c = closes[p["interval"]]
        key = (json.dumps(p, sort_keys=True), len(c))
        if key not in cache:
            v = indicator(p, c)
            # Drop floating point noise, so that a price can equal its average.
            cache[key] = None if v is None else round(v, 9)
        return cache[key]

    def holds(cond, price, prev):
        if "all" in cond:
            return all([holds(c, price, prev) for c in cond["all"]])
        if "any" in cond:
            return any([holds(c, price, prev) for c in cond["any"]])
        l, r = value(cond["left"], price), value(cond["right"], price)
        pl, pr = prev.get(id(cond), (None, None))
        prev_values[id(cond)] = (l, r)
        if l is None or r is None:
            return False
        op = cond["op"]
        if op.startswith("crosses"):
            if pl is None or pr is None:
                return False
            return pl <= pr and l > r if op == "crosses_above" else pl >= pr and l < r
        return {"gt": l > r, "gte": l >= r, "lt": l < r, "lte": l <= r}[op]

    for t, price in ticks:
        if last:
            for name, sec in SECONDS.items():
                if int(t.timestamp()) // sec > int(last[0].timestamp()) // sec:
                    closes[name].append(last[1])
        now = holds(rule["condition"], price, dict(prev_values))
        if now and not active:
            out.append(t)
        active, last = now, (t, price)
    return out


# ---- data ----

def cmp(left, op, right):
    return {"left": left, "op": op, "right": right}


def ind(name, interval, **params):
    return {"indicator": dict(name=name, interval=interval, **params)}


PRICE = {"price": {}}


def conditions():
    yield cmp(PRICE, "gt", {"value": 0})
    yield cmp(PRICE, "crosses_above", {"value": 0})
    for op in ("gt", "gte", "lt", "lte", "crosses_above", "crosses_below"):
        yield cmp(PRICE, op, {"value": 100})
        yield cmp(PRICE, op, ind("sma", "1min", time_period=5))
        yield cmp(ind("ema", "5min", time_period=4), op, ind("sma", "5min", time_period=9))
    for interval in SECONDS:
        yield cmp(ind("rsi", interval, time_period=3), "crosses_below", {"value": 45})
        yield cmp(ind("roc", interval, time_period=3), "crosses_above", {"value": 0.02})
        yield cmp(PRICE, "gt", ind("bbands", interval, time_period=5, sd=1))
        yield cmp(PRICE, "lt", ind("bbands", interval, time_period=5, sd=1, output="lower_band"))
        yield cmp(ind("macd", interval, fast_period=2, slow_period=4, signal_period=2), "crosses_above",
                  ind("macd", interval, fast_period=2, slow_period=4, signal_period=2, output="macd_signal"))
    yield {"all": [cmp(PRICE, "gt", {"value": 99.5}),
                   {"any": [cmp(ind("rsi", "1min", time_period=7), "lt", {"value": 40}),
                            {"all": [cmp(PRICE, "lt", {"value": 100.5}),
                                     cmp(ind("roc", "5min", time_period=2), "gte", {"value": 0})]}]}]}
    yield {"any": [{"all": [{"any": [{"all": [cmp({"value": 100.2}, "crosses_below", PRICE)]}]}]}]}


def walk(rng, start, count):
    t, price, out = start, 100.0, []
    for _ in range(count):
        t += timedelta(milliseconds=rng.choice([0, 120, 900, 7000, 21000, 65000, 190000]))
        price = round(price + rng.choice([-0.2, -0.1, -0.05, 0, 0.05, 0.1, 0.2]), 2)
        out.append((t, price))
    return out


def iso(t):
    return t.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def wire(symbol, ticks):
    return [{"symbol": symbol, "price": p, "timestamp": iso(t)} for t, p in ticks]


def send(url, ticks, size):
    for i in range(0, len(ticks), size):
        st, body = http("POST", url + "/eval/ticks", {"ticks": ticks[i:i + size]}, TOKEN)
        if st != 200 or body != {"accepted": len(ticks[i:i + size])}:
            check("ticks accepted", False, f"{st} {body}")
            sys.exit(1)


def compare(url, user, rules, data, label):
    _, body = http("GET", f"{url}/users/{user}/alerts")
    got = Counter((a["rule_id"], a["symbol"], a["triggered_at"]) for a in body["alerts"])
    want = Counter()
    for rule_id, rule in rules.items():
        for s in rule["symbols"]:
            for t in expected(rule, data[s]):
                want[rule_id, s, iso(t)] += 1
    missing, extra = want - got, got - want
    detail = f"{sum(want.values())} expected, {sum(missing.values())} missing, {sum(extra.values())} extra"
    for (rule_id, s, t), n in list((missing or extra).items())[:3]:
        detail += f"\n         {'missing' if missing else 'extra'} {s} {t} {json.dumps(rules[rule_id]['condition'])[:150]}"
    check(label, not missing and not extra, detail)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", required=True)
    ap.add_argument("--ticks", type=int, default=1500, help="ticks per symbol")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--save-state")
    ap.add_argument("--after-restart")
    args = ap.parse_args()
    url = args.url.rstrip("/")
    start = datetime(2026, 12, 12, 9, 58, 30, tzinfo=timezone.utc)

    if args.after_restart:
        state = json.load(open(args.after_restart))
        user, rules, symbols, args.ticks, args.seed = (state[k] for k in ("user", "rules", "symbols", "ticks", "seed"))
    else:
        tag = secrets.token_hex(4)
        user, symbols = f"ticks-{tag}", [f"EVAL:{tag}-{i}" for i in range(3)]
    rng = random.Random(args.seed)
    data = {s: walk(rng, start, args.ticks) for s in symbols}
    merged = sorted((t, i, s, p) for i, s in enumerate(symbols) for t, p in data[s])
    # A stable sort would lose the order of equal times, so restore it from each symbol's own list.
    queues = {s: iter(data[s]) for s in symbols}
    merged = [(s, *next(queues[s])) for _, _, s, _ in merged]
    batch = [{"symbol": s, "price": p, "timestamp": iso(t)} for s, t, p in merged]
    half = len(batch) // 2

    if args.after_restart:
        print("After restart")
        send(url, batch[half:], 400)
        compare(url, user, rules, data, "alerts across the restart match the reference")
        sys.exit(bool(failures))

    print("Requests")
    one = wire(symbols[0], data[symbols[0]][:1])
    st, body = http("POST", url + "/eval/ticks", {"ticks": one})
    check("no token", st == 401 and "error" in body, f"{st}")
    st, body = http("POST", url + "/eval/ticks", {"ticks": one}, "wrong")
    check("wrong token", st == 401 and "error" in body, f"{st}")
    for name, ticks in {
        "symbol without EVAL:": [dict(one[0], symbol="BTC/USD")], "no price": [{k: one[0][k] for k in ("symbol", "timestamp")}],
        "bad timestamp": [dict(one[0], timestamp="yesterday")], "price as text": [dict(one[0], price="1")],
    }.items():
        st, body = http("POST", url + "/eval/ticks", {"ticks": ticks}, TOKEN)
        check(name, st == 400 and "error" in body, f"{st} {body}")

    rules = {}
    for i, condition in enumerate(conditions()):
        rule = {"name": f"rule {i}", "symbols": symbols, "condition": condition}
        st, body = http("POST", f"{url}/users/{user}/rules", rule)
        if st != 201:
            check("rule created", False, f"{st} {body} {condition}")
            sys.exit(1)
        rules[body["rule_id"]] = rule

    print("All or nothing")
    late = [{"symbol": symbols[1], "price": 1000, "timestamp": iso(start)},
            {"symbol": symbols[0], "price": 1000, "timestamp": iso(start)},
            {"symbol": symbols[0], "price": 1001, "timestamp": iso(start - timedelta(seconds=1))}]
    st, body = http("POST", url + "/eval/ticks", {"ticks": late}, TOKEN)
    check("a batch with a late tick is refused", st == 400 and "ticks[2]" in str(body), f"{st} {body}")
    _, body = http("GET", f"{url}/users/{user}/alerts")
    check("and none of it is applied", body["alerts"] == [])

    print("Alerts")
    began = time.time()
    send(url, batch[:half], 400)
    print(f"  [INFO] {half} ticks against {len(rules)} rules in {time.time() - began:.2f} s")
    if args.save_state:
        first = {s: [] for s in symbols}
        for s, t, p in merged[:half]:
            first[s].append((t, p))
        compare(url, user, rules, first, "first half matches the reference")
        json.dump({"user": user, "rules": rules, "symbols": symbols, "ticks": args.ticks, "seed": args.seed}, open(args.save_state, "w"))
        print(f"\nState saved to {args.save_state}. Now kill -9 the engine, start it, and run --after-restart.")
    else:
        send(url, batch[half:], 7)
        compare(url, user, rules, data, "alerts match the reference")
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
