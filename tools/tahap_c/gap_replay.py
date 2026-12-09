#!/usr/bin/env python3
"""Offline cost-gap analysis and counterfactual replay of the ED stabiliser on recorded runs (no testbed).

STATIC_LOCAL runs are open-loop: the applied route is always LOCAL, so their inputs do not depend on the
decisions and a replay with other parameters is an exact counterfactual. ED_DIAGNOSTIC moves the foreground,
so its inputs depend on earlier decisions; a replay there is only an estimate.
Run: python -I tools/tahap_c/gap_replay.py OUT.json RUN_DIR...   (exit 1 if the frozen-policy replay does not
reproduce the recorded actions, which would make every counterfactual meaningless)
"""
import json, sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "logschema"))
from evaluate import phases, phase_of, ts  # noqa: E402
import recompute  # noqa: E402

SITES = ("LOCAL", "NEIGHBOR", "CORE")
CLEAN_LAG_CYCLES = 3  # CPU input is up to ~30 s old: an ED cycle is LOCAL-loaded only if the 3 previous routes were LOCAL
RAMP_S = 60           # HOTSPOT cycles closer than this to the first hot request are the ramp, not the steady gap
QS = (50, 90, 95, 99, 100)


def load(run):
    manifest = json.loads((run / "manifest.json").read_text(encoding="utf-8"))
    plan = phases(manifest["config"])
    ds = [json.loads(line) for line in (run / "decision.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
    ds = sorted((d for d in ds if d["action"] != "BLOCKED"), key=lambda d: d["timestamp_utc"])
    static = manifest["config"]["method"] == "STATIC_LOCAL"
    for i, d in enumerate(ds):
        d["_t"], d["_phase"] = ts(d["timestamp_utc"]), phase_of(ts(d["timestamp_utc"]), plan)
        prev = [x["effective_destination"] for x in ds[max(0, i - CLEAN_LAG_CYCLES):i]]
        d["_clean"] = static or all(p == "LOCAL" for p in prev)
        e = d["ewma_cost"]
        d["_gap"] = e["LOCAL"] - min(e["NEIGHBOR"], e["CORE"])  # > 0: an alternative is cheaper than LOCAL
        d["_rel"] = d["_gap"] / e["LOCAL"]
    return manifest, recompute.policy(manifest), ds


def replay(ds, hysteresis, confirm, dwell, eps_tie, delta_abs=0.0, raw_gate=None, eps_raw=0.0, any_candidate=False):
    """controller.apply_tie_rule + controller.stabilize on the recorded EWMA costs, plus an optional absolute gate.

    raw_gate (v6 candidate, raw winner must equal the EWMA candidate): None = off; "reset" = disagreement holds and
    clears confirmation like hysteresis; "block" = confirmation keeps counting, only the switch itself waits.
    "Agree" means the EWMA candidate's raw cost is within eps_raw of the cheapest raw cost.
    any_candidate (v8 candidate): confirmation counts consecutive cycles that pass the gates whichever site is the
    candidate, so a NEIGHBOR/CORE flip no longer resets it; the switch goes to that cycle's candidate.
    """
    current, pend, cnt = ds[0]["current_destination"], None, 0
    last_switch = ds[0]["_t"].timestamp() - ds[0]["dwell_elapsed_s"]
    out = []
    for d in ds:
        e, r, now, action = d["ewma_cost"], d["raw_cost"], d["_t"].timestamp(), "HOLD"
        low = min(e.values())
        cand = next(s for s in SITES if e[s] - low <= eps_tie)
        agree = r[cand] - min(r.values()) <= eps_raw
        if cand == current:
            pend, cnt = None, 0
        elif (e[current] - e[cand]) / e[current] < hysteresis or e[current] - e[cand] < delta_abs \
                or (raw_gate == "reset" and not agree):
            pend, cnt = None, 0
        else:
            cnt, pend = (cnt + 1 if cand == pend or any_candidate else 1), cand
            if now - last_switch >= dwell and cnt >= confirm and (raw_gate != "block" or agree):
                action, pend, cnt, current, last_switch = "WOULD_SWITCH", None, 0, cand, now
        out.append((action, current))
    return out


def q(values):
    v = [x for x in values if x is not None]
    return {f"p{k}": round(recompute.nearest_rank(v, k), 4) for k in QS} | {"n": len(v)} if v else {"n": 0}


def outcome(ds, actions, t_hot):
    before = [ds[0]["current_destination"]] + [a[1] for a in actions[:-1]]  # replayed route entering each cycle
    sw = [(d, a, b) for d, a, b in zip(ds, actions, before) if a[0] == "WOULD_SWITCH"]
    per = {ph: sum(d["_phase"] == ph for d, *_ in sw) for ph in ("NORMAL", "HOTSPOT", "RECOVERY")}
    away = next(((d["_t"] - t_hot).total_seconds() for d, a, b in sw if d["_t"] >= t_hot and d["_phase"] == "HOTSPOT"
                 and b == "LOCAL"), None)
    hot_dest = [a[1] for d, a in zip(ds, actions) if d["_phase"] == "HOTSPOT"]
    return {"switches": per, "first_leave_local_hotspot_s": round(away, 1) if away is not None else None,
            "hotspot_cycles_on_local": hot_dest.count("LOCAL"), "end_of_recovery": actions[-1][1]}


def analyse(run):
    manifest, p, ds = load(run)
    cfg = manifest["config"]
    t_hot = ts(cfg["hotspot_first_request_utc"])
    frozen = dict(hysteresis=p["hysteresis"], confirm=p["confirm_cycles"], dwell=p["min_dwell_s"], eps_tie=p["epsilon_tie"],
                  delta_abs=p.get("delta_abs", 0.0),  # policy v2 had no absolute gate
                  raw_gate="reset" if "eps_raw" in p else None, eps_raw=p.get("eps_raw", 0.0),  # policy v5
                  any_candidate=p.get("confirm_rule") == "any_candidate")  # policy v7
    base = replay(ds, **frozen)
    mismatch = [d["cycle_id"] for d, a in zip(ds, base) if a[0] != d["action"] or a[1] != d["intended_destination"]]
    gaps = {ph: {"ewma_abs": q([d["_gap"] for d in ds if d["_phase"] == ph and d["_clean"]]),
                 "ewma_rel": q([d["_rel"] for d in ds if d["_phase"] == ph and d["_clean"]])}
            for ph in ("NORMAL", "RECOVERY")}
    steady = [d for d in ds if d["_phase"] == "HOTSPOT" and d["_clean"] and d["_t"] >= t_hot + timedelta(seconds=RAMP_S)]
    gaps["HOTSPOT_steady"] = {"ewma_abs_min": round(min(d["_gap"] for d in steady), 4) if steady else None,
                              "ewma_abs_p50": q([d["_gap"] for d in steady]).get("p50"), "n": len(steady)}
    # reaction anatomy: first HOTSPOT cycles as the controller saw them
    hot = [d for d in ds if d["_t"] >= t_hot][:8]
    anatomy = [{"t_s": round((d["_t"] - t_hot).total_seconds(), 1), "cpu_L": round(d["cpu_ratio"]["LOCAL"], 3),
                "lat_L_ms": d["latency_ms"]["LOCAL"], "raw_L": round(d["raw_cost"]["LOCAL"], 3),
                "ewma_L": round(d["ewma_cost"]["LOCAL"], 3), "ewma_best_alt": round(min(d["ewma_cost"]["NEIGHBOR"], d["ewma_cost"]["CORE"]), 3),
                "improvement": None if d["improvement"] is None else round(d["improvement"], 3),
                "action": d["action"], "reason": d["reason"], "pending": d["pending_count"]} for d in hot]
    w, wl = cfg.get("uniform_weights") or p["profile_weights"][cfg["profile"]], cfg["workload"]
    self_load = w["cpu"] * float(cfg["fg_rps"]) * wl["cpu_ms"] / 1000 / p["cpu_limit_cores"]
    return {"run": run.as_posix(), "method": cfg["method"], "probe_spread_s": cfg.get("probe_spread_s"),
            "hot_share": cfg["hot_share"], "open_loop_exact_replay": cfg["method"] == "STATIC_LOCAL",
            "frozen": frozen, "replay_mismatch": mismatch, "foreground_self_cost": round(self_load, 4),
            "gaps": gaps, "anatomy": anatomy, "baseline": outcome(ds, base, t_hot)}, ds, frozen, t_hot


def main(argv):
    out_path, runs = Path(argv[0]), [Path(r) for r in argv[1:]]
    loaded = [analyse(r) for r in runs]
    # Thresholds come from NORMAL of the balanced runs only; HOTSPOT is checked, never used. STATIC_LOCAL is the
    # source because its NORMAL is open-loop; ED NORMAL tails still carry the EWMA memory of its own moves.
    pools = {}
    for rep, ds, _, _ in loaded:
        if "NORMAL:22," in rep["hot_share"]:
            pools.setdefault(f"{rep['method']}|probe_spread_s={rep['probe_spread_s']}", []).extend(
                d["_gap"] for d in ds if d["_phase"] == "NORMAL" and d["_clean"])
    pooled = {k: q(v) for k, v in pools.items()}
    # moving the foreground lowers the old site and raises the new one by this much each (CPU term only)
    self_cost = max(rep["foreground_self_cost"] for rep, *_ in loaded if "NORMAL:22," in rep["hot_share"])
    sl = [g for k, v in pools.items() if k.startswith("STATIC_LOCAL") for g in v]
    cands = {"sl_normal_p95": recompute.nearest_rank(sl, 95), "sl_normal_max": max(sl), "self_cost": self_cost,
             "1.5*self_cost": 1.5 * self_cost, "2*self_cost": 2 * self_cost}
    for rep, ds, frozen, t_hot in loaded:
        rep["counterfactual"] = {}
        for name, delta in cands.items():
            rep["counterfactual"][f"delta_abs={name}"] = outcome(ds, replay(ds, **{**frozen, "delta_abs": delta}), t_hot)
            rep["counterfactual"][f"epsilon_tie={name}"] = outcome(ds, replay(ds, **{**frozen, "eps_tie": delta}), t_hot)
    report = {"normal_gap_pooled": pooled, "candidates": {k: round(v, 4) for k, v in cands.items()},
              "runs": [rep for rep, *_ in loaded]}
    out_path.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    bad = {rep["run"]: rep["replay_mismatch"] for rep in report["runs"] if rep["replay_mismatch"]}
    print(json.dumps({"candidates": report["candidates"], "replay_mismatch": bad}, indent=2))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
