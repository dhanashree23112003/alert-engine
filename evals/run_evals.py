#!/usr/bin/env python3
"""Evals for the alert engine. Standard library only, Python 3.8+.

  python3 run_evals.py --url https://your-engine.example.com
  python3 run_evals.py --url ... --only daily            # validation | crud | daily | fundamentals | stream
  python3 run_evals.py --url ... --save-state state.json # then kill -9, restart, and:
  python3 run_evals.py --url ... --after-restart state.json
"""
import argparse
import json
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timezone

SECTIONS = ("validation", "crud", "daily", "fundamentals", "stream")

# Which sections must fully pass for a level to count, and its points.
LEVELS = [
    {"level": 1, "name": "Daily data", "points": 10, "needs": ["reachability", "validation", "crud", "daily"]},
    {"level": 2, "name": "Stream", "points": 15, "needs": ["reachability", "validation", "crud", "stream"]},
    {"level": 3, "name": "Restart", "points": 15, "needs": ["reachability", "restart"]},
]


class Report:
    def __init__(self, echo=True):
        self.results, self.notes, self.echo = [], [], echo

    def section(self, title):
        if self.echo:
            print(f"\n{title}")

    def add(self, section, cid, ok, detail=""):
        self.results.append({"section": section, "id": cid, "ok": bool(ok), "detail": detail})
        if self.echo:
            print(f"  [{'PASS' if ok else 'FAIL'}] {cid} {detail}".rstrip())

    def note(self, text):
        self.notes.append(text)
        if self.echo:
            print(f"  [INFO] {text}")

    def summary(self):
        by = {}
        for r in self.results:
            p, t = by.get(r["section"], (0, 0))
            by[r["section"]] = (p + r["ok"], t + 1)
        sections = {s: {"passed": p, "total": t} for s, (p, t) in by.items()}
        levels, score, possible = [], 0, 0
        for lv in LEVELS:
            if not all(s in by for s in lv["needs"]):
                continue  # not covered by this run
            ok = all(by[s][0] == by[s][1] for s in lv["needs"])
            levels.append({"level": lv["level"], "name": lv["name"], "passed": ok,
                           "points": lv["points"] if ok else 0, "max": lv["points"]})
            score += lv["points"] if ok else 0
            possible += lv["points"]
        return {"sections": sections, "levels": levels, "score": score, "max_score": possible,
                "all_passed": all(r["ok"] for r in self.results)}

    def print_summary(self):
        s = self.summary()
        print("\nSummary")
        for name, v in s["sections"].items():
            print(f"  {name:<11} {v['passed']}/{v['total']}")
        for lv in s["levels"]:
            print(f"  Level {lv['level']} ({lv['name']}): {'pass' if lv['passed'] else 'fail'}, {lv['points']}/{lv['max']}")
        if s["levels"]:
            print(f"  Score: {s['score']}/{s['max_score']} for the levels this run covers")
        return s


def http(method, url, body=None, raw=None, timeout=30):
    data = raw.encode() if raw is not None else (json.dumps(body).encode() if body is not None else None)
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, _json(r.read().decode() or "null")
    except urllib.error.HTTPError as e:
        return e.code, _json(e.read().decode() or "null")
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        return 0, {"error": str(e)}


def _json(text):
    try:
        return json.loads(text)
    except ValueError:
        return text


def items(payload, key):
    """Accept a bare list or {"<key>": [...]}."""
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict) and isinstance(payload.get(key), list):
        return payload[key]
    return []


def rid(rule):
    return str(rule.get("rule_id", rule.get("id", "")))


def ts(value):
    """Parse RFC 3339 strings or unix seconds/milliseconds into an aware datetime."""
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000 if value > 1e11 else value, timezone.utc)
    s = str(value).replace("Z", "+00:00")
    if len(s) == 10:
        s += "T00:00:00+00:00"
    d = datetime.fromisoformat(s)
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def now_iso():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class Engine:
    def __init__(self, base, user):
        self.base, self.user = base.rstrip("/"), user

    def u(self, path, user=None):
        return f"{self.base}/users/{urllib.parse.quote(user or self.user, safe='')}{path}"

    def create(self, rule, user=None):
        return http("POST", self.u("/rules", user), body=rule)

    def rules(self):
        return items(http("GET", self.u("/rules"))[1], "rules")

    def alerts(self, since, user=None):
        q = urllib.parse.urlencode({"since": since})
        return items(http("GET", self.u(f"/alerts?{q}", user))[1], "alerts")


def run_health(base, rep):
    """The engine is reachable if listing rules for a fresh user returns 200."""
    rep.section("Reachability")
    st, _ = http("GET", Engine(base, f"eval-probe-{secrets.token_hex(4)}").u("/rules"))
    rep.add("reachability", "reachable", st == 200, f"GET /users/{{id}}/rules returned {st}")
    return st == 200


def run_validation(eng, cases, rep):
    rep.section("Validation")
    for c in cases:
        st, body = (http("POST", eng.u("/rules"), raw=c["raw_body"]) if "raw_body" in c
                    else eng.create(c["body"]))
        ok = st == c["expect_status"]
        if ok and st == 400:
            ok = bool(body) and body != "null"
            detail = f"400, reason: {json.dumps(body)[:80]}" if ok else "400 but no reason in the body"
        elif ok:
            ok = isinstance(body, dict) and bool(body.get("rule_id"))
            detail = "201 with rule_id" if ok else "201 but no rule_id in the body"
        else:
            detail = f"expected {c['expect_status']}, got {st}"
        rep.add("validation", c["id"], ok, f"{c['description']}: {detail}")


def run_crud(eng, rep):
    rep.section("CRUD")
    rule = {"name": "crud", "symbols": ["EUR/USD"],
            "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1e9}}}
    st, body = eng.create(rule)
    new_id = str(body.get("rule_id", "")) if isinstance(body, dict) else ""
    rep.add("crud", "C01", st == 201 and bool(new_id), f"create returns 201 with rule_id (got {st})")
    if not new_id:
        return
    rep.add("crud", "C02", new_id in {rid(r) for r in eng.rules()}, "new rule appears in the list")
    st, _ = http("DELETE", eng.u(f"/rules/{urllib.parse.quote(new_id, safe='')}"))
    rep.add("crud", "C03", 200 <= st < 300, f"delete returns 2xx (got {st})")
    rep.add("crud", "C04", new_id not in {rid(r) for r in eng.rules()}, "deleted rule is gone from the list")
    other = Engine(eng.base, eng.user + "-other")
    rep.add("crud", "C05", not other.rules(), "another user does not see these rules")


def run_daily(eng, cases, rep, section="daily", title="Daily backtest"):
    rep.section(title)
    for c in cases:
        st, body = eng.create(c["rule"])
        if st != 201 or not isinstance(body, dict) or not body.get("rule_id"):
            rep.add(section, c["id"], False, f"{c['description']}: create failed ({st})")
            continue
        url = eng.u(f"/rules/{urllib.parse.quote(str(body['rule_id']), safe='')}/backtest?days={c['days']}")
        st, payload = http("GET", url, timeout=120)
        if st != 200:
            rep.add(section, c["id"], False, f"{c['description']}: backtest returned {st}")
            continue
        got = Counter()
        for a in items(payload, "alerts"):
            try:
                got[(a["symbol"], ts(a["triggered_at"]).date().isoformat())] += 1
            except (KeyError, ValueError, TypeError):
                got[("<unparseable>", json.dumps(a)[:60])] += 1
        want = Counter((e["symbol"], e["date"]) for e in c["expected"])
        missing, extra = sorted((want - got).elements()), sorted((got - want).elements())
        detail = c["description"]
        if missing:
            detail += f" | missing {missing}"
        if extra:
            detail += f" | extra or repeated {extra}"
        rep.add(section, c["id"], not missing and not extra, detail)


def run_stream(eng, cases, wait, rep):
    rep.section(f"Stream (about {wait + 30} s)")
    since = now_iso()
    created = {}
    for c in cases:
        st, body = eng.create(c["rule"])
        if st == 201 and isinstance(body, dict) and body.get("rule_id"):
            created[str(body["rule_id"])] = c
        else:
            rep.add("stream", c["id"], False, f"{c['description']}: create failed ({st})")
    if not created:
        return None

    def counts():
        alerts = eng.alerts(since)
        return alerts, Counter(str(a.get("rule_id")) for a in alerts)

    deadline = time.time() + wait
    while time.time() < deadline:
        _, per = counts()
        if all(per[r] >= c["expected_count"] for r, c in created.items()):
            break
        time.sleep(3)
    time.sleep(30)  # anything that fires again in this window is a repeat
    alerts, per = counts()

    for r, c in created.items():
        rep.add("stream", c["id"], per[r] == c["expected_count"],
                f"{c['description']}: expected {c['expected_count']}, got {per[r]}")

    fields = {"alert_id", "rule_id", "symbol", "triggered_at", "detected_at", "values"}
    mine = [a for a in alerts if str(a.get("rule_id")) in created]
    lat, bad_fields, bad_order = [], 0, 0
    for a in mine:
        if not fields.issubset(a):
            bad_fields += 1
            continue
        try:
            d = (ts(a["detected_at"]) - ts(a["triggered_at"])).total_seconds()
        except (ValueError, TypeError):
            bad_fields += 1
            continue
        lat.append(d)
        bad_order += d < -0.5
    if mine:
        rep.add("stream", "S-FIELDS", bad_fields == 0, f"alerts carry {sorted(fields)} ({bad_fields} incomplete)")
        rep.add("stream", "S-ORDER", bad_order == 0, "triggered_at is the tick time, not after detected_at")
        ids = [a.get("alert_id") for a in mine]
        rep.add("stream", "S-UNIQUE", len(ids) == len(set(ids)), "alert_id values are unique")
    if lat:
        lat.sort()
        rep.note(f"detection latency: median {lat[len(lat) // 2]:.3f} s, max {lat[-1]:.3f} s (level 5 asks for under 1 s)")
    rep.add("stream", "S-ISOLATION", not eng.alerts(since, user=eng.user + "-other"),
            "another user receives none of these alerts")
    return {"user": eng.user, "since": since, "rules": {r: per[r] for r in created}}


def run_after_restart(eng, state, rep):
    rep.section("After restart (about 60 s)")
    have = {rid(r) for r in eng.rules()}
    rep.add("restart", "R01", set(state["rules"]).issubset(have), "all rules are still there")
    time.sleep(30)
    per = Counter(str(a.get("rule_id")) for a in eng.alerts(state["since"]))
    changed = {r: per[r] for r, n in state["rules"].items() if per[r] != n}
    rep.add("restart", "R02", not changed, "no alert repeated or lost after restart" + (f" | {changed}" if changed else ""))
    since = now_iso()
    st, body = eng.create({"name": "post-restart", "symbols": ["BTC/USD"],
                           "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 0}}})
    new_id = str(body.get("rule_id")) if isinstance(body, dict) else ""
    fired = False
    for _ in range(10):
        if any(str(a.get("rule_id")) == new_id for a in eng.alerts(since)):
            fired = True
            break
        time.sleep(3)
    rep.add("restart", "R03", st == 201 and fired, "stream is live again: a new rule fires within 30 s")


def run(url, cases, only=SECTIONS, stream_wait=60, user=None, rep=None):
    """Run the suite. Returns (report, state); state is set when stream ran, for the restart check."""
    rep = rep or Report()
    state = None
    if not run_health(url, rep):
        rep.note("engine is not reachable; stopping")
        return rep, state
    eng = Engine(url, user or f"eval-{secrets.token_hex(4)}")
    if "validation" in only:
        run_validation(eng, cases["validation"], rep)
    if "crud" in only:
        run_crud(eng, rep)
    if "daily" in only:
        run_daily(eng, cases["daily"], rep)
    if "fundamentals" in only and cases.get("fundamentals"):
        run_daily(eng, cases["fundamentals"], rep, "fundamentals", "Fundamentals backtest (level 6)")
    if "stream" in only:
        state = run_stream(eng, cases["stream"], stream_wait, rep)
    return rep, state


def after_restart(url, state, rep=None):
    rep = rep or Report()
    if run_health(url, rep):
        run_after_restart(Engine(url, state["user"]), state, rep)
    return rep


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", required=True)
    ap.add_argument("--cases", default="public_cases.json")
    ap.add_argument("--only", default=",".join(SECTIONS))
    ap.add_argument("--stream-wait", type=int, default=60, help="seconds to wait for stream alerts")
    ap.add_argument("--user", default=None)
    ap.add_argument("--save-state", default=None, help="write stream rules here for the restart check")
    ap.add_argument("--after-restart", default=None, help="state file written by --save-state")
    args = ap.parse_args()

    cases = json.load(open(args.cases))
    if "valid_until" in cases and datetime.now(timezone.utc) >= ts(cases["valid_until"]):
        print(f"NOTE: daily expectations may be stale: {cases.get('valid_note', cases['valid_until'])}.")

    if args.after_restart:
        rep = after_restart(args.url, json.load(open(args.after_restart)))
    else:
        rep, state = run(args.url, cases, set(args.only.split(",")), args.stream_wait, args.user)
        if args.save_state and state:
            json.dump(state, open(args.save_state, "w"), indent=2)
            print(f"\nState saved to {args.save_state}. Now kill -9 the engine, start it, and run --after-restart.")
    s = rep.print_summary()
    sys.exit(0 if s["all_passed"] and rep.results else 1)


if __name__ == "__main__":
    main()
