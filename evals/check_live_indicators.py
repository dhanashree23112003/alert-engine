#!/usr/bin/env python3
"""Compares the indicators the engine computes on live ticks with the API's values for the same candles (level 4).

  TWELVEDATA_API_KEY=... python3 check_live_indicators.py --url https://your-engine.example.com
"""
import argparse
import json
import os
import secrets
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

KEY = os.environ["TWELVEDATA_API_KEY"]
LENGTH = {"1min": 60, "5min": 300, "1h": 3600}
SPECS = [("sma", {"time_period": 20}), ("ema", {"time_period": 20}), ("rsi", {"time_period": 14}), ("macd", {}),
         ("bbands", {"time_period": 20}), ("roc", {"time_period": 10})]


def http(url, body=None, headers=None):
    req = urllib.request.Request(url, None if body is None else json.dumps(body).encode(),
                                 {"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--symbols", default="BTC/USD,EUR/USD")
    ap.add_argument("--wait", type=int, default=45)
    a = ap.parse_args()
    user = "indicators-" + secrets.token_hex(4)
    rules = {}
    for symbol in a.symbols.split(","):
        for interval in LENGTH:
            for name, params in SPECS:
                # True for any value, so the alert carries the value at the first tick after the warm-up.
                cond = {"left": {"indicator": {"name": name, "interval": interval, **params}}, "op": "gt", "right": {"value": -1e9}}
                r = http(f"{a.url}/users/{user}/rules", {"name": name, "symbols": [symbol], "condition": cond})
                rules[r["rule_id"]] = (symbol, interval, name, params)
    time.sleep(a.wait)
    alerts = {x["rule_id"]: x for x in http(f"{a.url}/users/{user}/alerts")["alerts"]}
    failed = 0
    for rule_id, (symbol, interval, name, params) in rules.items():
        if rule_id not in alerts:
            print(f"  [FAIL] {symbol} {interval} {name}: no alert")
            failed += 1
            continue
        alert = alerts[rule_id]
        tick = datetime.fromisoformat(alert["triggered_at"].replace("Z", "+00:00"))
        sec = LENGTH[interval]
        candle = datetime.utcfromtimestamp(int(tick.timestamp()) // sec * sec) - timedelta(seconds=sec)
        q = urllib.parse.urlencode({"symbol": symbol, "interval": interval, "timezone": "UTC", "outputsize": 10, **params})
        values = http(f"https://api.twelvedata.com/{name}?{q}", headers={"Authorization": "apikey " + KEY})["values"]
        row = next((v for v in values if v["datetime"] == candle.strftime("%Y-%m-%d %H:%M:%S")), None)
        got = next(iter(alert["values"].values()))
        want = float(next(v for k, v in row.items() if k != "datetime")) if row else None
        off = None if want is None else 0 if got == want else abs(got - want) / abs(want or 1) * 100
        ok = off is not None and off <= 0.5
        failed += not ok
        print(f"  [{'PASS' if ok else 'FAIL'}] {symbol} {interval} {name}: engine {got}, API {want}, off by {off if off is None else round(off, 4)}%")
    sys.exit(bool(failed))


if __name__ == "__main__":
    main()
