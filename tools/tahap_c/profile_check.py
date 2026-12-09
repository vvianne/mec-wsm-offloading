#!/usr/bin/env python3
"""Per-profile checks of one schema-v2 run directory. Read-only; never touches the testbed.

Kept apart from evaluate.py on purpose: evaluate.py (tahap-c-v6.1) is frozen and its verdicts must stay identical.

  python -I tools/tahap_c/profile_check.py report RUN_DIR
      profile isolation (decision, request, DNS qname, request body) and SLO violation per phase.
      Exit 0 = isolation PASS, 1 = FAIL.
  python -I tools/tahap_c/profile_check.py replay RUN_DIR [--weights 0.8/0.2,0.5/0.5,0.3/0.7]
      shadow replay of controller.stabilize with other latency/CPU weights on the logged inputs.
      STATIC_LOCAL runs only: their inputs do not depend on the route, so the replay is exact.
"""
import argparse
import hashlib
import importlib.util
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT))
import evaluate  # noqa: E402  (also puts tools/logschema on sys.path)
import recompute  # noqa: E402

SITES = evaluate.SITES
PHASES = ("NORMAL", "HOTSPOT", "RECOVERY")


def _runner():
    spec = importlib.util.spec_from_file_location("runner_for_profile_check",
                                                  ROOT / "tools/shadow/wsm_prelim_gnb2_runner.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def isolation(run, manifest, logs):
    """Every decision, request and DNS query of a single-profile run belongs to the run's profile."""
    cfg = manifest["config"]
    profile, domain = cfg["profile"], cfg["domain"]
    bad = []
    if domain != f"{profile}.face.mec.local.":
        bad.append(f"domain {domain} does not match profile {profile}")
    other = sorted({d["profile"] for d in logs["decision"]} - {profile})
    if other:
        bad.append(f"decision rows of other profiles: {other}")
    other = sorted({r["profile"] for r in logs["request"]} - {profile})
    if other:
        bad.append(f"request rows of other profiles: {other}")
    qnames = sorted({r["dns_qname"] for r in logs["request"]} - {domain})
    if qnames:
        bad.append(f"requests resolved other names: {qnames}")
    meta = run / "metadata.json"
    if meta.is_file():
        sent = json.loads(meta.read_text(encoding="utf-8"))["body_sha256"]
        want = hashlib.sha256(_runner().workload_body(cfg["workload"])).hexdigest()
        if sent != want:
            bad.append(f"foreground body sha256 {sent} != workload {profile} {want}")
    else:
        bad.append("metadata.json missing: request body not verifiable")
    return bad


def slo_by_phase(logs, slo_ms):
    """Measured foreground per phase; a failed request counts as a violation."""
    out = {}
    for phase in PHASES:
        rows = [r for r in logs["request"] if r["phase"] == phase]
        ok = [r["time_total_ms"] for r in rows if r["outcome"] == "OK"]
        row = {"requests": len(rows), "failed": len(rows) - len(ok),
               "p50_ms": recompute.nearest_rank(ok, 50) if ok else None,
               "p95_ms": recompute.nearest_rank(ok, 95) if ok else None, "slo_ms": slo_ms}
        if slo_ms is not None and rows:
            n = sum(r["outcome"] != "OK" or r["time_total_ms"] > slo_ms for r in rows)
            row.update(violations=n, violation_pct=round(100 * n / len(rows), 3))
        out[phase] = row
    return out


def report(run):
    manifest, logs = recompute.load(run)
    cfg = manifest["config"]
    bad = isolation(run, manifest, logs)
    return {"run_id": run.name, "profile": cfg["profile"], "method": cfg["method"], "fg_rps": cfg["fg_rps"],
            "workload": cfg["workload"], "isolation": {"verdict": "FAIL" if bad else "PASS", "problems": bad},
            "slo_by_phase": slo_by_phase(logs, cfg["workload"].get("slo_ms"))}


def replay(run, weights):
    """Shadow ED with other weights on the logged inputs of a STATIC_LOCAL run, using the frozen controller."""
    from controller import controller as ed
    manifest, logs = recompute.load(run)
    cfg = manifest["config"]
    if cfg["method"] != "STATIC_LOCAL":
        raise SystemExit("STOP: replay is exact only for STATIC_LOCAL runs (ED inputs depend on the route)")
    plan = evaluate.phases(cfg)
    t_hot = evaluate.ts(cfg["hotspot_first_request_utc"])
    rows = sorted((d for d in logs["decision"] if d["action"] != "BLOCKED"), key=lambda d: d["timestamp_utc"])
    # Replay with the run's own frozen policy, not the controller's current one (lat_ref and gates change per version).
    own = recompute.policy(manifest)
    saved = {name: getattr(ed, name) for name in OWN_POLICY}
    for name, (key, default) in OWN_POLICY.items():
        setattr(ed, name, own.get(key, default))
    try:
        return {"run_id": run.name, **_replay(ed, cfg, plan, t_hot, rows, weights, own)}
    finally:
        for name, value in saved.items():
            setattr(ed, name, value)


# controller globals read by update_ewma / apply_tie_rule / stabilize -> (policy key, value if the key is absent)
OWN_POLICY = {"HYSTERESIS": ("hysteresis", None), "DELTA_ABS": ("delta_abs", 0.0), "EPS_RAW": ("eps_raw", 0.0),
              "MIN_DWELL": ("min_dwell_s", None), "CONFIRM_CYCLES": ("confirm_cycles", None),
              "EWMA_ALPHA": ("ewma_alpha", None), "EPSILON_TIE": ("epsilon_tie", 0.0), "LAT_REF": ("lat_ref_ms", None)}


def _replay(ed, cfg, plan, t_hot, rows, weights, own):
    out = {}
    for w_lat, w_cpu in weights:
        current, previous, events, holds = "LOCAL", None, [], {}
        state = {"pending_candidate": None, "pending_count": 0, "last_switch": float("-inf")}
        for d in rows:
            raw = {s: w_lat * d["latency_ms"][s] / ed.LAT_REF + w_cpu * d["cpu_ratio"][s] for s in SITES}
            smooth = ed.update_ewma(previous, raw)
            previous = smooth
            candidate, _ = ed.apply_tie_rule(smooth, min(smooth.values()))
            t = evaluate.ts(d["timestamp_utc"])
            phase = evaluate.phase_of(t, plan)
            action, reason, _ = ed.stabilize(current, candidate, smooth[candidate], smooth, state,
                                             t.timestamp(), raw if "eps_raw" in own else None)
            if candidate != current:
                key = f"{phase}:{reason}"
                holds[key] = holds.get(key, 0) + 1
            if action == "WOULD_SWITCH":
                events.append({"phase": phase, "t_from_hotspot_s": round((t - t_hot).total_seconds(), 1),
                               "from": current, "to": candidate})
                current, state["last_switch"] = candidate, t.timestamp()
        out[f"{w_lat}/{w_cpu}"] = {"switches": events, "candidate_differs": holds}
    return {"profile": cfg["profile"], "policy_version": own["version"], "replay": out}


def parse_weights(text):
    pairs = [tuple(float(x) for x in item.split("/")) for item in text.split(",") if item]
    if any(len(p) != 2 or abs(sum(p) - 1) > 1e-9 or min(p) < 0 for p in pairs):
        raise SystemExit("STOP: --weights items must be latency/cpu summing to 1, e.g. 0.8/0.2")
    return pairs


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=("report", "replay"))
    p.add_argument("run", type=Path)
    p.add_argument("--weights", default="0.8/0.2,0.5/0.5,0.3/0.7")
    args = p.parse_args(argv)
    result = report(args.run) if args.command == "report" else replay(args.run, parse_weights(args.weights))
    print(json.dumps(result, indent=2, default=str))
    return 1 if args.command == "report" and result["isolation"]["verdict"] != "PASS" else 0


if __name__ == "__main__":
    sys.exit(main())
