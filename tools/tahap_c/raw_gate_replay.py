#!/usr/bin/env python3
"""Offline replay of the v6 candidate rule "switch only if the raw winner equals the EWMA candidate" (no testbed).

Each run is replayed with its own frozen policy and with policy v4 (tahap-c-v5, delta_abs 0.15), each without the
gate and with both gate variants of gap_replay.replay. C2/C3 are judged as tools/tahap_c/evaluate.py does them.
STATIC_LOCAL replays are exact (open loop); ED_DIAGNOSTIC replays are only estimates, the inputs depend on decisions.
Run: python -I tools/tahap_c/raw_gate_replay.py OUT.json RUN_DIR...   (exit 1 if the no-gate replay with the run's
own policy does not reproduce the recorded actions)
"""
import json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evaluate import METRICS_LAG_MAX_S, T_CYCLE_MAX_S, ts  # noqa: E402
from gap_replay import load, replay  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
V5 = json.loads((ROOT / "controller" / "parameter-policy-v4.json").read_text(encoding="utf-8"))
GATES = (None, "reset", "block")


def params(p):
    return dict(hysteresis=p["hysteresis"], confirm=p["confirm_cycles"], dwell=p["min_dwell_s"],
                eps_tie=p["epsilon_tie"], delta_abs=p.get("delta_abs", 0.0),
                raw_gate="reset" if "eps_raw" in p else None, eps_raw=p.get("eps_raw", 0.0),
                any_candidate=p.get("confirm_rule") == "any_candidate")  # policy v7


def judge(ds, actions, t_hot, p):
    d_detect = METRICS_LAG_MAX_S + p["confirm"] * T_CYCLE_MAX_S + p["dwell"]
    before = [ds[0]["current_destination"]] + [a[1] for a in actions[:-1]]
    sw = [(d, b, a[1]) for d, a, b in zip(ds, actions, before) if a[0] == "WOULD_SWITCH" and d["_phase"] != "WARMUP"]
    per = {ph: [f"{b}>{to}" for d, b, to in sw if d["_phase"] == ph] for ph in ("NORMAL", "HOTSPOT", "RECOVERY")}
    away = next(((d["_t"] - t_hot).total_seconds() for d, b, _ in sw
                 if d["_t"] >= t_hot and d["_phase"] == "HOTSPOT" and b == "LOCAL"), None)
    flaps = sum(1 for (d1, b1, _), (d2, _, to2) in zip(sw, sw[1:])
                if to2 == b1 and (d2["_t"] - d1["_t"]).total_seconds() < 2 * d_detect)
    return {"switches": per, "C1": "PASS" if not per["NORMAL"] else "FAIL",
            "C2_delay_s": None if away is None else round(away, 1), "C2_bound_s": d_detect,
            "C2": "PASS" if away is not None and away <= d_detect else "FAIL",
            "C3": "PASS" if away is not None and not flaps and len(per["RECOVERY"]) <= 1 else "FAIL",
            "flaps": flaps, "end": actions[-1][1]}


def analyse(run):
    manifest, own, ds = load(run)
    cfg = manifest["config"]
    t_hot = ts(cfg["hotspot_first_request_utc"])
    base = replay(ds, **params(own))
    mismatch = [d["cycle_id"] for d, a in zip(ds, base) if a[0] != d["action"] or a[1] != d["intended_destination"]]
    disagree = {ph: sum(1 for d in ds if d["_phase"] == ph and d["raw_winner"] != d["candidate"])
                for ph in ("NORMAL", "HOTSPOT", "RECOVERY")}
    out = {"run": run.as_posix(), "method": cfg["method"], "policy": own["version"], "replay_mismatch": mismatch,
           "raw_vs_ewma_disagree_cycles": disagree, "results": {}}
    for pname, p in (("own", params(own)), ("v5", params(V5))):
        for gate in GATES:
            out["results"][f"{pname}|gate={gate}"] = judge(ds, replay(ds, **{**p, "raw_gate": gate}), t_hot, p)
    return out


def main(argv):
    out_path, reports = Path(argv[0]), [analyse(Path(r)) for r in argv[1:]]
    out_path.write_text(json.dumps(reports, indent=2, default=str) + "\n", encoding="utf-8")
    for rep in reports:
        print(f"\n{rep['run']}  {rep['method']} policy={rep['policy']} disagree={rep['raw_vs_ewma_disagree_cycles']}"
              + (f"  MISMATCH={rep['replay_mismatch'][:3]}" if rep["replay_mismatch"] else ""))
        for k, r in rep["results"].items():
            sw = {ph: ",".join(v) or "-" for ph, v in r["switches"].items()}
            print(f"  {k:18} C1={r['C1']} C2={r['C2']}({r['C2_delay_s']}) C3={r['C3']} flaps={r['flaps']} "
                  f"N[{sw['NORMAL']}] H[{sw['HOTSPOT']}] R[{sw['RECOVERY']}] end={r['end']}")
    return 1 if any(rep["replay_mismatch"] for rep in reports) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
