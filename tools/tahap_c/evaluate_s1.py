#!/usr/bin/env python3
"""S1 evaluator, candidate final rule tahap-c-v8.1 (19 Nov 2026; awaiting supervisor confirmation).
evaluate.py stays the frozen tahap-c-v8 evaluator; verdicts of the two are never pooled.
Rationale, procedure and audit: docs/desain-eksperimen-final.md section 5.5.

Only difference from evaluate.py: evaluate(run, validity_run=None). When validity_run is given (the paired
STATIC_LOCAL run), hotspot validity V5 (degradation_invalid) and V6 (hotspot_ok: LOCAL/NEIGHBOR CPU window)
are computed from that run's data instead of the run's own. Every other check (V0-V4, V7, C1-C6) still
uses the run itself. A STATIC_LOCAL run is judged on its own data, as before.
This module never writes into a run directory; see tools/tahap_c/s1_reeval.py.
"""
import json, math, statistics, sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "logschema"))
import recompute  # noqa: E402

PLAN_VERSION = "tahap-c-v1"
METRICS_LAG_MAX_S = 45
T_CYCLE_MAX_S = 20               # median cycle period above this invalidates the bounds below
EWMA_SETTLE_CYCLES = 9           # (1 - 0.3)^9 < 0.05
# detection bound = lag + confirm_cycles * T + dwell; recovery adds EWMA settling (policy values)
BLOCKED_MAX_FRACTION = 0.10
HOT_LOCAL_CPU_MIN = 0.60         # median LOCAL cpu ratio in HOTSPOT (after metrics lag)
HOT_LOCAL_CPU_FACTOR = 2.0       # ... and at least 2x the NORMAL median
HOT_NEIGHBOR_CPU_MAX = 0.40
LOAD_ERROR_MAX = 0.05
SITES = ("LOCAL", "NEIGHBOR", "CORE")

# tahap-c-v2: redistribution runs (config has hot_share). Runs without it keep the v1 rules above.
PLAN_VERSION_V2 = "tahap-c-v2"
V2_HOT_LOCAL_CPU_FACTOR = 1.5    # 50:50 to 90:10 is 1.8x by rate alone, so v1's 2.0 cannot be reached
V2_RATE_TOLERANCE = 0.02         # realized rate vs the offered rate; widened to 3 sigma on short phases
V2_SHARE_TOLERANCE_PCT = 2.0     # realized background share on the hot site vs --hot-share, percentage points
V2_HOT_P95_FACTOR = 2.0          # hotspot exists only if LOCAL p95 HOTSPOT / NORMAL is at least this
V2_OTHER_P95_RISE = 0.20         # ... and the other site's p95 rises by at most this; a fall is expected, its load drops
# tahap-c-v4: runs whose policy has delta_abs. RECOVERY need not return to LOCAL (decision 10 Nov 2026):
# C3 passes on no flap and at most one RECOVERY switch, with or without a return. Every other rule is v2.
PLAN_VERSION_V4 = "tahap-c-v4"
# tahap-c-v5: same rules as v4; only the policy differs (delta_abs 0.15). Plan version follows the policy version.
# tahap-c-v6: same rules again; policy v5 adds the raw-agreement gate eps_raw.
# tahap-c-v6.1 (11 Nov 2026): hotspot validity falls back to the window from t_hot also when NEIGHBOR has no sample
# before ED left LOCAL. Verdicts of every older run are unchanged (docs/tahap-c-plan-v6.1.md).
# tahap-c-v7 (12 Nov 2026): same rules as v6.1; policy v6 makes the latency input TCP connect RTT (lat_ref 5 ms)
# and sets delta_abs 0.11. A v7 verdict is never pooled with an older one.
# tahap-c-v8 (16 Nov 2026): same rules as v7; policy v7 only changes confirm_rule to any_candidate.
PLAN_BY_POLICY = {"v3": PLAN_VERSION_V4, "v4": "tahap-c-v5", "v5": "tahap-c-v6.1", "v6": "tahap-c-v7", "v7": "tahap-c-v8"}
FOREGROUND, BG_HOT = "foreground", "bg_hot"  # every other "bg_*" stream is background on a non-hot site


def ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def phases(config):
    """[(name, start, end)] from phase_schedule and phase_origin_utc."""
    start, out = ts(config["phase_origin_utc"]), []
    for item in filter(None, config["phase_schedule"].split(",")):
        name, sec = item.split(":")
        end = start + timedelta(seconds=float(sec))
        out.append((name.strip().upper(), start, end))
        start = end
    return out


def phase_of(when, plan):
    for name, start, end in plan:
        if start <= when < end:
            return name
    return "AFTER_SCHEDULE" if plan and when >= plan[-1][2] else "BEFORE_SCHEDULE"


def redistribution_phases(logs, plan):
    """Per phase and stream: arrivals, rate, p95; plus the background share on the hot site."""
    origin, out = plan[0][1], {}

    def summary(group, seconds):
        ok = [r["time_total_ms"] for r in group if r["outcome"] == "OK"]
        return {"arrivals": len(group), "rate_rps": len(group) / seconds,
                "p95_ms": recompute.nearest_rank(ok, 95) if ok else None}

    for name, start, end in plan:
        lo, hi = (start - origin).total_seconds(), (end - origin).total_seconds()
        rows = [r for r in logs["load"] if lo <= r["t_sched_offset_s"] < hi]
        names = {FOREGROUND, BG_HOT} | {r["stream"] for r in logs["load"]}
        streams = {s: summary([r for r in rows if r["stream"] == s], hi - lo) for s in sorted(names)}
        background = sum(v["arrivals"] for s, v in streams.items() if s != FOREGROUND)
        out[name] = {"seconds": hi - lo, "streams": streams, "bg_rate_rps": background / (hi - lo),
                     "hot_share_pct": 100 * streams[BG_HOT]["arrivals"] / background if background else None}
    return out


def redistribution_invalid(cfg, per_phase):
    fg_rps, bg_rps, bad = float(cfg["fg_rps"]), float(cfg["bg_total_rps"]), []
    want = {n.strip().upper(): float(v) for n, v in (item.split(":") for item in filter(None, cfg["hot_share"].split(",")))}

    def check_rate(label, name, got, offered, seconds):
        tolerance = max(V2_RATE_TOLERANCE, 3 / math.sqrt(offered * seconds))
        if abs(got / offered - 1) > tolerance:
            bad.append(f"{name}: realized {label} rate {got:.3f} rps vs {offered} (tolerance {tolerance:.3f})")

    for name, row in per_phase.items():
        check_rate("foreground", name, row["streams"][FOREGROUND]["rate_rps"], fg_rps, row["seconds"])
        if bg_rps:
            check_rate("background", name, row["bg_rate_rps"], bg_rps, row["seconds"])
            if row["hot_share_pct"] is None or abs(row["hot_share_pct"] - want[name]) > V2_SHARE_TOLERANCE_PCT:
                bad.append(f"{name}: realized hot share {row['hot_share_pct']} vs {want[name]}")
    return bad


def degradation_invalid(per_phase):
    """A v2 hotspot needs measured latency damage on LOCAL with the other site unaffected, so CPU alone cannot pass."""
    p95 = lambda phase, stream: per_phase[phase]["streams"][stream]["p95_ms"]
    hot_n, hot_h = p95("NORMAL", BG_HOT), p95("HOTSPOT", BG_HOT)
    others = [s for s in per_phase["NORMAL"]["streams"] if s not in (FOREGROUND, BG_HOT)]
    pairs = {s: (p95("NORMAL", s), p95("HOTSPOT", s)) for s in others}
    if None in (hot_n, hot_h) or not others or any(None in pair for pair in pairs.values()) or hot_h < V2_HOT_P95_FACTOR * hot_n \
            or any(h > (1 + V2_OTHER_P95_RISE) * n for n, h in pairs.values()):
        return [f"hotspot did not degrade LOCAL: LOCAL p95 {hot_n} to {hot_h}, other sites p95 {pairs}"]
    return []


def _hotspot_source(run):
    """Config, logs, phase plan, valid decisions and t_hot of the run whose data judges V5/V6."""
    manifest, logs = recompute.load(run)
    cfg = manifest["config"]
    plan = phases(cfg)
    decisions = sorted(logs["decision"], key=lambda d: d["timestamp_utc"])
    for d in decisions:
        d["_t"] = ts(d["timestamp_utc"])
    ok = [d for d in decisions if d["action"] != "BLOCKED"]
    bounds = {name: (start, end) for name, start, end in plan}
    t_hot = ts(cfg["hotspot_first_request_utc"]) if cfg.get("hotspot_first_request_utc") else bounds["HOTSPOT"][0]
    return cfg, logs, plan, ok, t_hot


def evaluate(run, validity_run=None):
    manifest, logs = recompute.load(run)
    policy = recompute.policy(manifest)
    cfg = manifest["config"]
    d_detect = METRICS_LAG_MAX_S + policy["confirm_cycles"] * T_CYCLE_MAX_S + policy["min_dwell_s"]
    d_recover = METRICS_LAG_MAX_S + (EWMA_SETTLE_CYCLES + policy["confirm_cycles"]) * T_CYCLE_MAX_S + policy["min_dwell_s"]
    plan = phases(cfg)
    bounds = {name: (start, end) for name, start, end in plan}
    decisions = sorted(logs["decision"], key=lambda d: d["timestamp_utc"])
    for d in decisions:
        d["_t"], d["_phase"] = ts(d["timestamp_utc"]), phase_of(ts(d["timestamp_utc"]), plan)
    ok = [d for d in decisions if d["action"] != "BLOCKED"]
    invalid = []

    # V0 validity
    _, diffs = recompute.recompute_decisions(manifest, logs)
    untraceable = recompute.trace_requests(logs)
    if diffs or untraceable:
        invalid.append(f"recompute FAIL: {len(diffs)} decision mismatches, {len(untraceable)} untraceable requests")
    periods = [(b["_t"] - a["_t"]).total_seconds() for a, b in zip(decisions, decisions[1:])]
    period = statistics.median(periods) if periods else None
    if period is None or period > T_CYCLE_MAX_S:
        invalid.append(f"median cycle period {period} s > {T_CYCLE_MAX_S} s")
    blocked = 1 - len(ok) / len(decisions) if decisions else 1
    if blocked > BLOCKED_MAX_FRACTION:
        invalid.append(f"BLOCKED fraction {blocked:.3f} > {BLOCKED_MAX_FRACTION}")
    for name in ("WARMUP", "NORMAL", "HOTSPOT", "RECOVERY"):
        if name not in bounds:
            invalid.append(f"phase {name} missing from phase_schedule")
    if invalid:
        return {"verdict": "BLOCKED", "invalid": invalid}
    for event in manifest["invalid_run_events"]:
        invalid.append(f"invalid_run_event: {event}")
    if manifest["guard"].get("origin") != "MOCK":
        after = run / "guard-after.txt"
        if not manifest["guard"].get("files"):
            invalid.append("guard before missing (--guard-file)")
        if not after.is_file() or not after.read_text(encoding="utf-8").startswith("OK"):
            invalid.append("guard-after.txt missing or not OK")
        if not manifest["git_commit"] or manifest["git_dirty"] is not False:
            invalid.append(f"code not frozen: git_commit {manifest['git_commit']}, git_dirty {manifest['git_dirty']}")
        notes = run / "run-notes.txt"
        lines = [line.strip() for line in notes.read_text(encoding="utf-8").splitlines()] if notes.is_file() else []
        events = [line for line in lines if line.startswith("EVENT:")]
        if events:
            invalid.append(f"operator events: {events}")
        elif "NO_EVENTS" not in lines:  # explicit attestation: an empty file must not pass as "nothing happened"
            invalid.append("run-notes.txt missing or without NO_EVENTS")
    t_hot = ts(cfg["hotspot_first_request_utc"]) if cfg.get("hotspot_first_request_utc") else bounds["HOTSPOT"][0]
    loads = logs.get("load", [])
    load_err = sum(r["outcome"] != "OK" for r in loads) / len(loads) if loads else 0.0
    if load_err > LOAD_ERROR_MAX:
        invalid.append(f"hotspot load error rate {load_err:.3f} > {LOAD_ERROR_MAX}")
    limit = policy["cpu_limit_cores"]
    redistribution = bool(cfg.get("hot_share"))
    per_phase = redistribution_phases(logs, plan) if redistribution else None
    # S1: V5/V6 data source. Without validity_run this is the run itself (identical to evaluate.py).
    if validity_run is not None:
        v_cfg, v_logs, v_plan, v_ok, v_t_hot = _hotspot_source(validity_run)
        if redistribution and v_cfg.get("hot_share") != cfg.get("hot_share"):
            invalid.append("S1 validity run has a different hot_share")
        v_per_phase = redistribution_phases(v_logs, v_plan) if redistribution else None
    else:
        v_cfg, v_logs, v_plan, v_ok, v_t_hot, v_per_phase = cfg, logs, plan, ok, t_hot, per_phase
    if redistribution:
        invalid += redistribution_invalid(cfg, per_phase) + degradation_invalid(v_per_phase)
    # After leaving LOCAL its load is gone and NEIGHBOR may hold it all, so v2 judges only the time before.
    left_local = next((d["_t"] for d in ok if d["_t"] >= t_hot and d["effective_destination"] != "LOCAL"),
                      None) if redistribution else None
    v_left_local = next((d["_t"] for d in v_ok if d["_t"] >= v_t_hot and d["effective_destination"] != "LOCAL"),
                        None) if redistribution else None
    cpu_factor = V2_HOT_LOCAL_CPU_FACTOR if redistribution else HOT_LOCAL_CPU_FACTOR

    def cpu_median(site, phase, after=None, before=None):
        vals = [min(r["millicores"] / 1000 / limit, 1.0) for r in v_logs["cpu"]
                if r["destination"] == site and r["millicores"] is not None
                and phase_of(ts(r["timestamp_utc"]), v_plan) == phase
                and (after is None or ts(r["sample_timestamp_utc"]) >= after)
                and (before is None or ts(r["sample_timestamp_utc"]) < before)]
        return statistics.median(vals) if vals else None

    hot_from = v_t_hot + timedelta(seconds=METRICS_LAG_MAX_S)
    # An ED that left LOCAL within the lag leaves no later sample; early samples only pull the median down.
    # tahap-c-v6.1: the same holds when only NEIGHBOR has no sample there (v6 ED left at +60 s, 15 s window).
    if redistribution and any(cpu_median(s, "HOTSPOT", hot_from, v_left_local) is None for s in ("LOCAL", "NEIGHBOR")):
        hot_from = v_t_hot
    hot_local = cpu_median("LOCAL", "HOTSPOT", hot_from, v_left_local)
    normal_local = cpu_median("LOCAL", "NORMAL")
    hot_neighbor = cpu_median("NEIGHBOR", "HOTSPOT", hot_from, v_left_local)
    hotspot_ok = (hot_local is not None and normal_local is not None and hot_neighbor is not None
                  and hot_local >= HOT_LOCAL_CPU_MIN and hot_local >= cpu_factor * normal_local
                  and hot_neighbor <= HOT_NEIGHBOR_CPU_MAX)
    if not hotspot_ok:
        invalid.append(f"hotspot did not occur: LOCAL hot {hot_local}, LOCAL normal {normal_local}, "
                       f"NEIGHBOR hot {hot_neighbor}")
    normal = [d for d in ok if d["_phase"] == "NORMAL"]
    if not normal or normal[-1]["effective_destination"] != "LOCAL":
        invalid.append("destination at end of NORMAL is not LOCAL: hotspot switch not testable")
    facts = {"median_cycle_period_s": period, "blocked_fraction": round(blocked, 4),
             "hotspot_first_request_utc": t_hot.isoformat(), "load_attempts": len(loads),
             "load_error_rate": round(load_err, 4), "cpu_local_hotspot_median": hot_local,
             "cpu_local_normal_median": normal_local, "cpu_neighbor_hotspot_median": hot_neighbor,
             "d_detect_s": d_detect, "d_recover_s": d_recover}
    if redistribution:
        facts.update(per_phase=per_phase, left_local_utc=left_local.isoformat() if left_local else None,
                     hotspot_validity_source=str(validity_run) if validity_run is not None else "self",
                     validity_per_phase=v_per_phase if validity_run is not None else None)
    if invalid:
        return {"verdict": "BLOCKED", "invalid": invalid, "facts": facts}

    switches = [d for d in ok if d["action"] == "WOULD_SWITCH" and d["_phase"] != "WARMUP"]
    crit = {}
    # C1 Normal: no switch; noise absorbed by stabilisation is reported, not judged
    n_sw = [d for d in switches if d["_phase"] == "NORMAL"]
    flips = sum(1 for a, b in zip(normal, normal[1:]) if a["raw_winner"] != b["raw_winner"])
    held = {}
    for d in normal:
        if d["candidate"] != d["current_destination"]:
            held[d["reason"]] = held.get(d["reason"], 0) + 1
    crit["C1_normal_no_switch"] = {"verdict": "PASS" if not n_sw else "FAIL", "switches": len(n_sw),
                                   "raw_winner_flips": flips, "candidate_differs_reasons": held}
    # C2 detection delay
    away = [d for d in switches if d["current_destination"] == "LOCAL" and d["_t"] >= t_hot
            and d["_phase"] == "HOTSPOT"]
    delay = (away[0]["_t"] - t_hot).total_seconds() if away else None
    crit["C2_detect_delay"] = {"verdict": "PASS" if delay is not None and delay <= d_detect else "FAIL",
                               "delay_s": delay, "bound_s": d_detect,
                               "switched_to": away[0]["intended_destination"] if away else None}
    # C3 recovery and flapping
    dest = away[0]["intended_destination"] if away else None
    gaps = [(d["ewma_cost"][dest] - d["ewma_cost"]["LOCAL"]) / d["ewma_cost"][dest]
            for d in normal if dest and d["ewma_cost"][dest] > 0]
    gap = statistics.median(gaps) if gaps else None
    expect_return = gap is not None and gap >= policy["hysteresis"]
    rec_start = bounds["RECOVERY"][0]
    back = [d for d in switches if d["_phase"] == "RECOVERY" and d["intended_destination"] == "LOCAL"]
    ret_delay = (back[0]["_t"] - rec_start).total_seconds() if back else None
    flaps = [(a["cycle_id"], b["cycle_id"]) for a, b in zip(switches, switches[1:])
             if b["intended_destination"] == a["current_destination"]
             and (b["_t"] - a["_t"]).total_seconds() < 2 * d_detect]
    rec_sw = [d for d in switches if d["_phase"] == "RECOVERY"]
    # Returning in time without flapping passes; not returning passes only when the idle gap is
    # below hysteresis (policy keeps the route by design) and nothing switched in RECOVERY.
    v4 = PLAN_BY_POLICY.get(policy["version"])  # tahap-c-v4 or later: delta_abs policy
    if dest is None or flaps or len(rec_sw) > 1:
        c3 = "FAIL"
    elif v4:
        c3 = "PASS" if ret_delay is not None else "PASS_NO_RETURN"
    elif ret_delay is not None:
        c3 = "PASS" if ret_delay <= d_recover else "FAIL"
    else:
        c3 = "FAIL" if expect_return or rec_sw else "PASS_NO_RETURN_BY_DESIGN"
    crit["C3_recovery"] = {"verdict": c3, "idle_gap_vs_hysteresis": [gap, policy["hysteresis"]],
                           "return_expected": expect_return, "return_delay_s": ret_delay, "bound_s": d_recover,
                           "recovery_switches": len(rec_sw), "flaps": flaps}
    # C4 effective destination = decision; DNS answer = that destination's IP
    static = cfg.get("method") == "STATIC_LOCAL"
    by_cycle = {d["cycle_id"]: d for d in ok}
    bad_eff = [d["cycle_id"] for d in ok
               if d["effective_destination"] != ("LOCAL" if static else d["intended_destination"])]
    ips = cfg["expected_ips"]
    bad_dns = [r["request_id"] for r in logs["request"] if r["outcome"] == "DNS_FAIL" or
               (r["cycle_id"] in by_cycle and r["dns_answer"] != ips[by_cycle[r["cycle_id"]]["effective_destination"]])]
    # v2 backends report identity: an OK request without one is a failure (recompute already checks the value)
    no_backend = [r["request_id"] for r in logs["request"] if redistribution and r["outcome"] == "OK" and not r["backend_id"]]
    crit["C4_effective_destination"] = {
        "verdict": "PASS" if not bad_eff and not bad_dns and not no_backend else "FAIL", "decision_mismatch": bad_eff[:5],
        "dns_mismatch": bad_dns[:5], "backend_id_verified": any(r["backend_id"] for r in logs["request"]),
        **({"ok_without_backend_id": no_backend[:5]} if redistribution else {})}
    # C5 traceability (already required for validity)
    crit["C5_traceability"] = {"verdict": "PASS", "requests": len(logs["request"]),
                               "decisions": len(decisions)}
    if redistribution and not static:
        # background stays pinned, so the proof of moving is measured requests answered by the new destination
        backend = next((r["backend_id"] for r in logs["cpu"] if r["destination"] == dest), None)
        moved = [r for r in logs["request"] if away and r["outcome"] == "OK" and r["phase"] == "HOTSPOT"
                 and r["backend_id"] == backend and ts(r["timestamp_utc"]) >= away[0]["_t"]]
        crit["C6_load_moved"] = {"verdict": "PASS" if moved else "FAIL", "destination": dest,
                                 "requests_served_after_switch": len(moved)}
    passed = all(c["verdict"].startswith("PASS") for c in crit.values())
    plan_version = v4 or (PLAN_VERSION_V2 if redistribution else PLAN_VERSION)
    if validity_run is not None:
        plan_version += "+S1"  # e.g. tahap-c-v8+S1 = tahap-c-v8.1 candidate
    return {"plan_version": plan_version, "verdict": "PASS" if passed else "FAIL", "facts": facts, "criteria": crit}


def main(argv=None):
    """Usage: evaluate_s1_draft.py RUN_DIR [SL_PAIR_RUN_DIR]. Prints JSON only; never writes into RUN_DIR."""
    args = argv or sys.argv[1:]
    run = Path(args[0])
    report = {"run_id": run.name, **evaluate(run, Path(args[1]) if len(args) > 1 else None)}
    print(json.dumps(report, indent=2, default=str))
    return {"PASS": 0, "FAIL": 1}.get(report["verdict"], 2)


if __name__ == "__main__":
    sys.exit(main())
