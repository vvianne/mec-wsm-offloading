#!/usr/bin/env python3
"""Tahap B analysis: recompute tables from raw schema-v1 logs. Independent of controller code.

1. Verify manifest file hashes/row counts and every row against the schema.
2. Recompute the decision cost table (latency median, CPU ratio, components, raw cost, EWMA,
   candidate) from probe.jsonl + cpu.jsonl + the policy file; compare with decision.jsonl exactly.
3. Trace every request to its decision cycle; check DNS answer and backend_id against the decision.
4. Write decision_table.csv and request_table.csv (per phase x backend: n, ok, p50, p95 of time_total_ms).

Run: python -I tools/logschema/recompute.py RUN_DIR    (exit 0 only when everything matches)
"""
import csv, hashlib, json, statistics, sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import schema  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
SITES = ("LOCAL", "NEIGHBOR", "CORE")


def load(run):
    manifest = schema.check("manifest", json.loads((run / "manifest.json").read_text(encoding="utf-8")))
    logs = {}
    for kind, meta in manifest["files"].items():
        raw = (run / meta["path"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != meta["sha256"]:
            raise ValueError(f"{kind}: sha256 differs from manifest")
        logs[kind] = [schema.check(kind, json.loads(line)) for line in raw.decode("utf-8").splitlines()]
        if len(logs[kind]) != meta["rows"]:
            raise ValueError(f"{kind}: row count differs from manifest")
    return manifest, logs


def policy(manifest):
    """The policy file whose canonical hash the run recorded, so older runs keep their own values."""
    for path in sorted((ROOT / "controller").glob("parameter-policy-v*.json")):
        p = json.loads(path.read_text(encoding="utf-8"))
        if hashlib.sha256(json.dumps(p, sort_keys=True, separators=(",", ":")).encode()).hexdigest() \
                == manifest["policy_sha256"]:
            return p
    raise ValueError("policy file hash differs from manifest")


def nearest_rank(values, q):
    v = sorted(values)
    return v[max(0, -(-q * len(v) // 100) - 1)]


def recompute_decisions(manifest, logs):
    p = policy(manifest)
    probes, cpus = defaultdict(lambda: defaultdict(list)), defaultdict(dict)
    # v7 runs: RTT = min TCP connect time; older runs (no or other latency_signal): median HTTP total
    rtt = manifest["config"].get("latency_signal") == "tcp_connect_min"
    field, estimate = ("time_connect_ms", min) if rtt else ("time_total_ms", statistics.median)
    for r in logs["probe"]:
        if r["status"] == "OK":
            probes[r["cycle_id"]][r["destination"]].append(r[field])
    for r in logs["cpu"]:
        cpus[r["cycle_id"]][r["destination"]] = min(r["millicores"] / 1000 / p["cpu_limit_cores"], 1.0)
    table, diffs, prev = [], [], None
    for d in logs["decision"]:
        # runs with fixed weights record them; older runs followed the policy's per-profile weights
        w = manifest["config"].get("uniform_weights") or p["profile_weights"][d["profile"]]
        cid = d["cycle_id"]
        if d["action"] == "BLOCKED":  # blocked cycles never advance EWMA (controller.main, runner)
            if not d["reason"]:
                diffs.append((cid, "reason", None, "BLOCKED needs a reason"))
            table.append({"cycle_id": cid, "blocked": True, "reason": d["reason"]})
            continue
        if any(not probes[cid][s] for s in SITES):
            diffs.append((cid, "action", d["action"], "BLOCKED (no valid probe)"))
            table.append({"cycle_id": cid, "blocked": True})
            continue
        lat = {s: estimate(probes[cid][s]) for s in SITES}
        cpu = cpus[cid]
        lcost = {s: w["latency"] * lat[s] / p["lat_ref_ms"] for s in SITES}
        ccost = {s: w["cpu"] * cpu[s] for s in SITES}
        raw = {s: lcost[s] + ccost[s] for s in SITES}
        a = p["ewma_alpha"]
        ewma = dict(raw) if prev is None else {s: a * raw[s] + (1 - a) * prev[s] for s in SITES}
        prev = ewma
        low = min(ewma.values())  # F2 P4: first within epsilon_tie in LOCAL, NEIGHBOR, CORE order
        cand = next(s for s in SITES if ewma[s] - low <= p["epsilon_tie"])
        row = {"cycle_id": cid, "blocked": False, "latency_ms": lat, "cpu_ratio": cpu, "latency_cost": lcost,
               "cpu_cost": ccost, "raw_cost": raw, "ewma_cost": ewma, "candidate": cand}
        for k, v in row.items():
            if k not in ("cycle_id", "blocked") and d[k] != v:
                diffs.append((cid, k, d[k], v))
        table.append(row)
    return table, diffs


def trace_requests(logs):
    decisions = {d["cycle_id"]: d for d in logs["decision"]}
    backend_of = {r["destination"]: r["backend_id"] for r in logs["cpu"]}
    problems = []
    for r in logs["request"]:
        d = decisions.get(r["cycle_id"])
        if d is None:
            problems.append((r["request_id"], "no decision cycle"))
        elif r["intended_destination"] != d["intended_destination"]:
            problems.append((r["request_id"], "intended differs from decision"))
        elif (r["outcome"] in ("OK", "HTTP_ERROR") and r["backend_id"] is not None
              and r["backend_id"] != backend_of[d["effective_destination"]]):
            # backend_id null = backend does not report identity; counted as unverified in main()
            problems.append((r["request_id"], f"backend {r['backend_id']} != effective {d['effective_destination']}"))
    return problems


def request_table(logs):
    groups = defaultdict(list)
    for r in logs["request"]:
        groups[(r["phase"], r["backend_id"] or (f"target:{r['target']}" if r["target"] else "-"))].append(r)
    rows = []
    for (phase, backend), rs in groups.items():
        ok = [r["time_total_ms"] for r in rs if r["outcome"] == "OK"]
        rows.append({"phase": phase, "backend_id": backend, "attempts": len(rs), "ok": len(ok),
                     "failed": len(rs) - len(ok),
                     "p50_total_ms": statistics.median(ok) if ok else None,
                     "p95_total_ms": nearest_rank(ok, 95) if ok else None})
    return rows


def write_csv(path, rows):
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for r in rows:
            w.writerow({k: json.dumps(v) if isinstance(v, dict) else v for k, v in r.items()})


def main(argv=None):
    run = Path((argv or sys.argv[1:])[0])
    manifest, logs = load(run)
    table, diffs = recompute_decisions(manifest, logs)
    problems = trace_requests(logs)
    write_csv(run / "decision_table.csv", table)
    write_csv(run / "request_table.csv", request_table(logs))
    switches = [(d["cycle_id"], d["current_destination"], d["intended_destination"])
                for d in logs["decision"] if d["action"] == "WOULD_SWITCH"]
    # present in every row is enforced by schema.check; this lists fields that were always null
    never = {k: [f for f in schema.FIELDS[k] if all(r[f] is None for r in rows)] for k, rows in logs.items()}
    report = {"run_id": manifest["run_id"], "rows": {k: len(v) for k, v in logs.items()},
              "fields_always_null": never,
              "decisions_recomputed": len(table), "decision_mismatches": len(diffs), "mismatch_sample": diffs[:5],
              "requests_untraceable": len(problems), "trace_sample": problems[:5],
              "requests_backend_unverified": sum(1 for r in logs["request"]
                                                 if r["outcome"] in ("OK", "HTTP_ERROR") and r["backend_id"] is None),
              "decisions_blocked": sum(1 for d in logs["decision"] if d["action"] == "BLOCKED"),
              "switches": switches,
              "verdict": "PASS" if not diffs and not problems else "FAIL"}
    print(json.dumps(report, indent=2, default=str))
    return 0 if report["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
