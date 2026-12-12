#!/usr/bin/env python3
"""Load test through POST /eval/ticks. Standard library only.

  EVAL_TOKEN=... python3 load_test.py --url http://localhost:8080 --users 300 --rules 5000 --symbols 200 --ticks 100000

Every rule is "price gt X", so the right number of alerts is known: one each time the price rises from X or below to above X.
"""
import argparse
import json
import os
import random
import secrets
import time
import urllib.parse
from bisect import bisect_left
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection, HTTPSConnection
from threading import local

TOKEN = os.environ.get("EVAL_TOKEN", "")
connections = local()


def http(base, method, path, body=None):
    u = urllib.parse.urlparse(base)
    if not hasattr(connections, "c"):
        connections.c = (HTTPSConnection if u.scheme == "https" else HTTPConnection)(u.netloc, timeout=120)
    connections.c.request(method, path, None if body is None else json.dumps(body),
                          {"Content-Type": "application/json", "Authorization": "Bearer " + TOKEN})
    r = connections.c.getresponse()
    data = r.read()
    # A proxy may deliver a DELETE twice; the second one finds nothing.
    if r.status >= 300 and not (method == "DELETE" and r.status == 404):
        raise RuntimeError(f"{method} {path}: {r.status} {data[:200]}")
    return json.loads(data or b"null")


def percentile(values, p):
    return sorted(values)[min(len(values) - 1, int(len(values) * p))]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", required=True)
    ap.add_argument("--users", type=int, default=300)
    ap.add_argument("--rules", type=int, default=5000)
    ap.add_argument("--symbols", type=int, default=200)
    ap.add_argument("--ticks", type=int, default=100000)
    ap.add_argument("--batch", type=int, default=500)
    ap.add_argument("--parallel", type=int, default=16)
    a = ap.parse_args()
    rng, tag = random.Random(7), secrets.token_hex(4)
    symbols = [f"EVAL:{tag}-{i}" for i in range(a.symbols)]
    pool = ThreadPoolExecutor(a.parallel)

    rules = [(f"load-{tag}-{i % a.users}", symbols[i % a.symbols], round(rng.uniform(95, 105), 2)) for i in range(a.rules)]
    began = time.time()
    created = list(pool.map(lambda r: http(a.url, "POST", f"/users/{r[0]}/rules", {
        "name": "load", "symbols": [r[1]],
        "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": r[2]}}})["rule_id"], rules))
    print(f"{a.rules} rules for {a.users} users on {a.symbols} symbols created in {time.time() - began:.1f} s")

    # Each group of symbols is sent by one worker, so a symbol's ticks stay in order.
    start, want = datetime.now(timezone.utc).replace(microsecond=0), 0
    thresholds = {s: sorted(r[2] for r in rules if r[1] == s) for s in symbols}
    groups = [symbols[i::a.parallel] for i in range(a.parallel)]
    plans = []
    for group in filter(None, groups):
        price, ticks = {s: 100.0 for s in group}, []
        previous = {s: None for s in group}
        for n in range(a.ticks // len(groups)):
            s = group[n % len(group)]
            price[s] = round(price[s] + rng.choice([-0.5, -0.1, 0.1, 0.5]), 2)
            below = 0 if previous[s] is None else bisect_left(thresholds[s], previous[s])
            want += max(0, bisect_left(thresholds[s], price[s]) - below)
            previous[s] = price[s]
            ticks.append({"symbol": s, "price": price[s], "timestamp": (start + timedelta(milliseconds=100 * n)).isoformat()})
        plans.append([ticks[i:i + a.batch] for i in range(0, len(ticks), a.batch)])

    def run(batches):
        times = []
        for b in batches:
            t = time.time()
            http(a.url, "POST", "/eval/ticks", {"ticks": b})
            times.append(time.time() - t)
        return times

    began = time.time()
    times = [t for ts in pool.map(run, plans) for t in ts]
    took, sent = time.time() - began, sum(len(b) for p in plans for b in p)
    print(f"{sent} ticks in {took:.1f} s, {sent / took:.0f} a second, in requests of {a.batch}")
    print(f"request time until all alerts are saved: median {percentile(times, .5) * 1000:.0f} ms, "
          f"p99 {percentile(times, .99) * 1000:.0f} ms, max {max(times) * 1000:.0f} ms")

    users = sorted({r[0] for r in rules})
    alerts = [x for u in pool.map(lambda u: http(a.url, "GET", f"/users/{u}/alerts")["alerts"], users) for x in u]
    ok = len(alerts) == want and len({x["alert_id"] for x in alerts}) == len(alerts)
    print(f"alerts: {len(alerts)}, expected {want}: {'PASS' if ok else 'FAIL'}")

    list(pool.map(lambda x: http(a.url, "DELETE", f"/users/{x[0][0]}/rules/{x[1]}"), zip(rules, created)))
    raise SystemExit(not ok)


if __name__ == "__main__":
    main()
