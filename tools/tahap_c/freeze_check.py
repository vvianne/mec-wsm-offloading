#!/usr/bin/env python3
"""Freeze check for the main experiment (offline, read-only).

  python -I tools/tahap_c/freeze_check.py              every frozen file still has its frozen sha256
  python -I tools/tahap_c/freeze_check.py RUN_DIR...   each run manifest matches the frozen configuration
  python -I tools/tahap_c/freeze_check.py --rehash     rewrite the file hashes (creation or a dated amendment only)
Exit 0 = everything matches, 1 = at least one mismatch (printed). Freeze: experiments/config/main-experiment-freeze.json.

Hashes are LF-normalised (runner.file_sha256), so a Windows CRLF checkout and the Linux clone on gnb-2 give the
same value, and it is the value a run manifest records. The policy hash is controller.POLICY_SHA256 (canonical JSON).
"""
import hashlib, json, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FREEZE = ROOT / "experiments" / "config" / "main-experiment-freeze.json"


def lf_sha256(path):
    return hashlib.sha256(Path(path).read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def policy_sha256(path):
    policy = json.loads(Path(path).read_text(encoding="utf-8"))
    return hashlib.sha256(json.dumps(policy, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def check_files(fz):
    bad = []
    for rel, want in fz["files"].items():
        p = ROOT / rel
        got = lf_sha256(p) if p.exists() else "missing"
        if got != want:
            bad.append(f"{rel}: {got} != frozen {want}")
    got = policy_sha256(ROOT / fz["identity"]["policy_file"])
    if got != fz["identity"]["policy_sha256"]:
        bad.append(f"policy canonical sha256 {got} != frozen {fz['identity']['policy_sha256']}")
    return bad


def scenario_load(fz, scen, cfg):
    """{hot_share, bg_total_rps} a run of cfg's kind gets in scen, or None when scen has no such run.
    Scenario forms: {hot_share} with the global workload.bg_total_rps (freeze 20-22 Nov, h65/h90);
    {per_profile: {profile: {hot_share, bg_total_rps}}} (ratio 90, S1); {mix, hot_share, bg_total_rps} (S2, mixed)."""
    mixed = cfg.get("profile") == "mixed" or bool(cfg.get("split"))
    if "mix" in scen:
        return scen if mixed else None
    if mixed:
        return None
    if "per_profile" in scen:
        return scen["per_profile"].get(cfg.get("profile"))
    return {"hot_share": scen["hot_share"], "bg_total_rps": fz["workload"]["bg_total_rps"]}


def check_run(fz, run_dir):
    """A single-profile run, a merged mixed run (profile 'mixed') or one split_mixed_run.py part of it."""
    m = json.loads((Path(run_dir) / "manifest.json").read_text(encoding="utf-8"))
    c, idt, wl = m["config"], fz["identity"], fz["workload"]
    bad = []

    def want(name, got, expected):
        if got != expected:
            bad.append(f"{name}: {got!r} != frozen {expected!r}")

    want("git_commit", m.get("git_commit"), idt["pod_code_commit"])
    want("git_dirty", m.get("git_dirty"), False)
    want("policy_sha256", m.get("policy_sha256"), idt["policy_sha256"])
    want("controller_sha256", m.get("controller_sha256"), idt["controller_sha256"])
    want("target_config_sha256", c.get("target_config_sha256"), idt["target_config_sha256"])
    want("latency_signal", c.get("latency_signal"), wl["latency_signal"])
    want("phase_schedule", c.get("phase_schedule"), wl["phase_schedule"])
    found = [(s, load) for s in fz["scenarios"].values()
             for load in [scenario_load(fz, s, c)] if load and load["hot_share"] == c.get("hot_share")]
    if not found:
        bad.append(f"hot_share {c.get('hot_share')!r} is no frozen scenario for profile {c.get('profile')!r}")
        return bad
    scen, load = found[0]
    want("bg_total_rps", c.get("bg_total_rps"), load["bg_total_rps"])
    if c.get("replication") not in scen["replications"] + fz["reserve_replications"]:
        bad.append(f"replication {c.get('replication')} not in the frozen set of this scenario or the reserve")
    if c.get("profile") == "mixed":
        want("mix", c.get("mix"), scen["mix"])
        for p, w in (c.get("workload") or {}).items():
            want(f"workload {p}", w, (wl["profiles"].get(p) or {}).get("workload"))
        return bad
    prof = wl["profiles"].get(c.get("profile"))
    if prof is None:
        bad.append(f"profile {c.get('profile')!r} not frozen")
        return bad
    want("fg_rps", c.get("fg_rps"), scen["mix"].get(c["profile"]) if c.get("split") else prof["fg_rps"])
    want("workload", c.get("workload"), prof["workload"])
    return bad


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    fz = json.loads(FREEZE.read_text(encoding="utf-8"))
    if args == ["--rehash"]:
        fz["files"] = {rel: lf_sha256(ROOT / rel) for rel in fz["files"]}
        FREEZE.write_text(json.dumps(fz, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
        args = []
    report = {"freeze files": check_files(fz)} if not args else {a: check_run(fz, a) for a in args}
    for name, bad in report.items():
        print(("OK   " if not bad else "FAIL ") + name)
        for b in bad:
            print("     " + b)
    return 1 if any(report.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
