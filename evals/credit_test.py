#!/usr/bin/env python3
"""Level 7: runs the engine against a fake API that allows 610 credits a minute, with daily rules on thousands of symbols.

  go build -o alert-engine . && python3 credit_test.py --engine ../alert-engine --symbols 1500 --users 300
"""
import argparse
import json
import os
import subprocess
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LIMIT = 610
steal = 0
lock, spent, refused, calls = threading.Lock(), Counter(), [], Counter()


class API(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        symbol = urllib.parse.parse_qs(url.query).get("symbol", [""])[0]
        minute = int(time.time()) // 60
        with lock:
            if minute not in spent and len(spent) == 1:
                spent[minute] += steal  # someone else was faster in the second minute
            spent[minute] += 1
            calls[url.path, symbol] += 1
            over = spent[minute] > LIMIT
            if over:
                refused.append((minute, time.time() % 60))
        if over:
            out = {"code": 429, "message": "out of credits", "status": "error"}
        elif url.path == "/time_series":
            today = datetime.now(timezone.utc).date()
            out = {"meta": {}, "status": "ok", "values": [
                {"datetime": str(today - timedelta(days=i)), "close": str(100 + i % 7)} for i in range(300)]}
        else:
            out = {"statistics": {"valuations_metrics": {"trailing_pe": 20}}}
        body = json.dumps(out).encode()
        self.send_response(429 if over else 200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", required=True)
    ap.add_argument("--symbols", type=int, default=1500)
    ap.add_argument("--users", type=int, default=300)
    ap.add_argument("--steal", type=int, default=400, help="credits someone else spends in the second minute, to force a 429")
    a = ap.parse_args()
    global steal
    steal = a.steal
    api = ThreadingHTTPServer(("127.0.0.1", 0), API)
    threading.Thread(target=api.serve_forever, daemon=True).start()
    port, base = 18099, "http://127.0.0.1:18099"
    env = dict(os.environ, PORT=str(port), DATABASE_PATH=os.path.join(tempfile.mkdtemp(), "engine.db"), TWELVEDATA_API_KEY="fake",
               TWELVEDATA_REST_URL=f"http://127.0.0.1:{api.server_port}", TWELVEDATA_STREAM_URL="ws://127.0.0.1:1")
    engine = subprocess.Popen([a.engine, "serve"], env=env, stdout=subprocess.DEVNULL)
    try:
        time.sleep(1)
        symbols = [f"S{i}" for i in range(a.symbols)]
        price = {"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 5}}}
        pe = {"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 30}}
        for u in range(a.users):  # every symbol is used by several users
            mine = [symbols[(u * 37 + k) % a.symbols] for k in range(a.symbols * 4 // a.users)]
            body = json.dumps({"symbols": mine, "condition": {"all": [price, pe]}}).encode()
            urllib.request.urlopen(urllib.request.Request(f"{base}/users/u{u}/rules", body, method="POST")).read()
        began, want = time.time(), None
        while time.time() - began < 1200:
            time.sleep(1)
            with lock:
                done = len([1 for (path, _) in calls if path == "/statistics"])
                want = want or len({s for u in range(a.users) for s in [symbols[(u * 37 + k) % a.symbols] for k in range(a.symbols * 4 // a.users)]})
            if done >= want:
                break
        time.sleep(3)
        print(f"{want} symbols, {a.users} users: {sum(calls.values())} requests in {time.time() - began:.0f} s")
        print("credits by minute:", dict(sorted(spent.items())))
        repeated = sum(n - 1 for n in calls.values())
        print(f"refused with 429: {len(refused)} (caused by the credits someone else takes in the second minute), requests repeated: {repeated}")
        by_minute = Counter(m for m, _ in refused)
        ok = done >= want and (refused or not a.steal) and all(n <= 16 for n in by_minute.values()) and repeated == len(refused)
        # At most the 16 requests already on their way may be refused; after that the engine must wait.
        print("PASS" if ok else "FAIL")
    finally:
        engine.kill()
    raise SystemExit(not ok)


if __name__ == "__main__":
    main()
