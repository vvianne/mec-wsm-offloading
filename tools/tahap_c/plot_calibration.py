#!/usr/bin/env python3
"""Figures for the v6 calibration discussion (KALIBRASI-V6-BAHAN-DISKUSI.md), computed from the recorded runs.

Offline only, reads results/ and writes PNGs. Needs matplotlib (experiments/requirements-analysis.txt).
Run: python tools/tahap_c/plot_calibration.py [OUT_DIR]   (default docs/figures/kalibrasi-v6; not -I, which hides a
user-site matplotlib)
Self-check: asserts the recomputed switch counts and p95 against the numbers recorded in docs/tahap-c-plan-v6.md.

Many pairs (pilot, main experiment): python tools/tahap_c/plot_calibration.py --multi OUT_DIR SEARCH_DIR...
finds every run manifest.json under the search dirs (runs/<run_id>/, runs/<run_id>/run/ and the per-profile dirs of
split_mixed_run.py), pairs ED_DIAGNOSTIC with STATIC_LOCAL by group (profile; "campuran-<profile>" for a split mixed
run) and --replication, and writes summary.md, summary.json, multi-paths.png and multi-p95.png. A run without
tahap_c_verdict.json is evaluated in memory. Two valid runs of one method and replication is an error (say which
one counts by passing narrower dirs); a BLOCKED run loses to a non-BLOCKED one and is listed as a repeat. A merged
mixed run (profile "mixed") is skipped: split it with tools/pod/split_mixed_run.py and pass the split dirs.
"""
import json, re, sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evaluate import evaluate, phases, phase_of, ts  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
RES = ROOT / "results"
SITES = ("LOCAL", "NEIGHBOR", "CORE")
COL = {"LOCAL": "#d62728", "NEIGHBOR": "#2ca02c", "CORE": "#1f77b4"}
PHASE_BG = {"WARMUP": "#eeeeee", "NORMAL": "#ffffff", "HOTSPOT": "#fde0dd", "RECOVERY": "#e5f5e0"}
RUNS = {  # label: run dir
    "v6 ED": "unified-cal-20261110-v6/r2-ed/runs/20261110T235239Z",
    "v6 SL": "unified-cal-20261110-v6/r2-sl/runs/20261110T231214Z",
    "v5 ED": "unified-cal-20261110-v5/r2-ed-b/runs/20261110T174226Z",
    "v5 SL": "unified-cal-20261110-v5/r2-sl/runs/20261110T164704Z",
}
ED_BY_VERSION = {  # ED_DIAGNOSTIC run of the r2 pair per version (same arrival trace)
    "v2": "unified-pilot-20261109/r2-ed/runs/20261109T184621Z",
    "v3": "unified-cal-20261110/r2-ed/runs/20261110T050339Z",
    "v4": "unified-cal-20261110-v4/r2-ed/runs/20261110T075056Z",
    "v4b": "unified-cal-20261110-v4b/r2-ed/runs/20261110T094437Z",
    "v5": "unified-cal-20261110-v5/r2-ed-b/runs/20261110T174226Z",
    "v6.1": "unified-cal-20261110-v6/r2-ed/runs/20261110T235239Z",
}
VERDICT = {"v2": "BLOCKED", "v3": "FAIL", "v4": "FAIL", "v4b": "BLOCKED", "v5": "FAIL", "v6.1": "PASS"}


def load(rel):
    run = RES / rel
    m = json.loads((run / "manifest.json").read_text(encoding="utf-8"))["config"]
    plan = phases(m)
    t0 = plan[0][1]
    ds = sorted((json.loads(x) for x in (run / "decision.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()),
                key=lambda d: d["timestamp_utc"])
    for d in ds:
        d["_m"] = (ts(d["timestamp_utc"]) - t0).total_seconds() / 60
        d["_phase"] = phase_of(ts(d["timestamp_utc"]), plan)
    hot = ts(m["hotspot_first_request_utc"])
    vf = run / "tahap_c_verdict.json"
    verdict = json.loads(vf.read_text(encoding="utf-8")) if vf.exists() else {"run_id": run.name, **evaluate(run)}
    return dict(cfg=m, plan=plan, t0=t0, ds=ds, hot=hot, verdict=verdict, run=run)


def switches(r):
    return [d for d in r["ds"] if d["action"] in ("SWITCH", "WOULD_SWITCH")]


def per_phase(r):
    c = {p: 0 for p in ("NORMAL", "HOTSPOT", "RECOVERY")}
    for d in switches(r):
        if d["_phase"] in c:
            c[d["_phase"]] += 1
    return c


def left_local_s(r):
    s = next((d for d in switches(r) if d["current_destination"] == "LOCAL" and ts(d["timestamp_utc"]) >= r["hot"]), None)
    return None if s is None else (ts(s["timestamp_utc"]) - r["hot"]).total_seconds()


def shade(ax, r, xlim=(-1e9, 1e9)):
    for name, a, b in r["plan"]:
        x0, x1 = (a - r["t0"]).total_seconds() / 60, (b - r["t0"]).total_seconds() / 60
        ax.axvspan(x0, x1, color=PHASE_BG[name], zorder=0)
        lo, hi = max(x0, xlim[0]), min(x1, xlim[1])
        if lo < hi:  # label only the visible part of the phase
            ax.text((lo + hi) / 2, 1.0, name, transform=ax.get_xaxis_transform(), ha="center", va="bottom", fontsize=8)


def fig_path(out):
    labels = [("v5 ED", "effective_destination", "v5 ED (FAIL C3): jalur pulang 2 langkah"),
              ("v6 ED", "effective_destination", "v6 ED (PASS): pulang 1 langkah"),
              ("v6 SL", "intended_destination", "v6 SL (shadow, foreground tetap LOCAL)")]
    fig, axes = plt.subplots(3, 1, figsize=(11, 6.5), sharex=True)
    for ax, (lab, key, title) in zip(axes, labels):
        r = RUNS_DATA[lab]
        shade(ax, r)
        x = [d["_m"] for d in r["ds"]]
        y = [SITES.index(d[key]) for d in r["ds"]]
        ax.step(x, y, where="post", color="black", lw=1.6)
        for d in switches(r):
            ax.annotate(f"{d['current_destination']}→{d['intended_destination']}\n+{d['_m']:.1f} min",
                        (d["_m"], SITES.index(d["intended_destination"])), xytext=(6, 4), textcoords="offset points",
                        fontsize=7.5, color="#444")
        ax.set_yticks(range(3), SITES)
        ax.set_ylim(-0.5, 2.6)
        ax.set_title(title, fontsize=9.5, loc="left", pad=14)
    axes[-1].set_xlabel("menit sejak awal run")
    fig.suptitle("Gambar 1. Destinasi foreground per siklus keputusan", fontsize=11)
    fig.tight_layout()
    fig.savefig(out / "01-jalur-destinasi.png", dpi=140)
    plt.close(fig)


def fig_costs(out, lab, fname, title, xlim=None, ylim=None, mark=()):
    r = RUNS_DATA[lab]
    fig, axes = plt.subplots(2, 1, figsize=(11, 6), sharex=True)
    for ax, key, name in ((axes[0], "raw_cost", "biaya raw (siklus ini)"), (axes[1], "ewma_cost", "biaya EWMA (alpha 0,3)")):
        shade(ax, r, xlim or (-1e9, 1e9))
        x = [d["_m"] for d in r["ds"]]
        for s in SITES:
            ax.plot(x, [d[key][s] for d in r["ds"]], color=COL[s], lw=1.3, label=s)
        for d in switches(r):
            ax.axvline(d["_m"], color="black", ls="--", lw=0.9)
        for d in r["ds"]:
            if d["reason"] == "raw_disagree":
                ax.axvline(d["_m"], color="#9467bd", ls=":", lw=1.6)
        for cid, txt, off in mark if key == "ewma_cost" else ():
            d = next(d for d in r["ds"] if d["cycle_id"].endswith(cid))
            ax.annotate(txt, (d["_m"], d[key][d["intended_destination"] if d["action"] != "HOLD" else d["candidate"]]),
                        xytext=off, textcoords="offset points", fontsize=7.5,
                        bbox=dict(boxstyle="round,pad=0.2", fc="white", ec="#999", lw=0.5),
                        arrowprops=dict(arrowstyle="->", lw=0.7))
        ax.set_ylabel(name, fontsize=9)
        if xlim:
            ax.set_xlim(*xlim)
        if ylim:
            ax.set_ylim(*ylim)
    axes[0].legend(loc="upper left", fontsize=8, ncol=3)
    axes[1].set_xlabel("menit sejak awal run (garis putus hitam = switch, garis titik ungu = HOLD raw_disagree)"
                       + ("\nsumbu-y dipotong: puncak HOTSPOT LOCAL lebih tinggi" if ylim and not xlim else ""))
    fig.suptitle(title, fontsize=11)
    fig.tight_layout()
    fig.savefig(out / fname, dpi=140)
    plt.close(fig)


def fig_cpu(out):
    fig, axes = plt.subplots(2, 1, figsize=(11, 5.5), sharex=True, sharey=True)
    for ax, lab in zip(axes, ("v6 SL", "v6 ED")):
        r = RUNS_DATA[lab]
        shade(ax, r)
        x = [d["_m"] for d in r["ds"]]
        for s in SITES:
            ax.plot(x, [d["cpu_ratio"][s] for d in r["ds"]], color=COL[s], lw=1.3, label=s)
        ax.axhline(0.60, color="#d62728", ls=":", lw=0.9)
        ax.set_ylabel("CPU / limit 1 core", fontsize=9)
        ax.set_title(lab, fontsize=9.5, loc="left", pad=14)
    axes[0].legend(loc="upper left", fontsize=8, ncol=3)
    axes[1].set_xlabel("menit sejak awal run (garis titik merah = ambang hotspot LOCAL 0,60)")
    fig.suptitle("Gambar 4. CPU per site: hotspot benar-benar terjadi di LOCAL", fontsize=11)
    fig.tight_layout()
    fig.savefig(out / "04-cpu-per-site.png", dpi=140)
    plt.close(fig)


def fg_p95(r):
    pp = r["verdict"]["facts"]["per_phase"]
    return [pp[p]["streams"]["foreground"]["p95_ms"] for p in ("NORMAL", "HOTSPOT", "RECOVERY")]


def fig_p95(out):
    labs = ("v5 SL", "v5 ED", "v6 SL", "v6 ED")
    col = {"v5 SL": "#bbbbbb", "v5 ED": "#9ecae1", "v6 SL": "#777777", "v6 ED": "#3182bd"}
    fig, ax = plt.subplots(figsize=(9, 4.5))
    w = 0.2
    for i, lab in enumerate(labs):
        v = fg_p95(RUNS_DATA[lab])
        xs = [k + (i - 1.5) * w for k in range(3)]
        ax.bar(xs, v, w, label=lab, color=col[lab])
        for x, val in zip(xs, v):
            ax.text(x, val + 15, f"{val:.0f}", ha="center", fontsize=7.5)
    ax.axhline(373, color="#d62728", ls=":", lw=1)
    ax.text(2.45, 380, "slo_ms 373 (sementara)", fontsize=7.5, color="#d62728", ha="right")
    ax.set_xticks(range(3), ["NORMAL", "HOTSPOT", "RECOVERY"])
    ax.set_ylabel("p95 latensi foreground (ms)")
    ax.legend(fontsize=8)
    ax.set_title("Gambar 5. p95 foreground per fase (SL = tanpa offloading, ED = dengan offloading)", fontsize=10.5)
    fig.tight_layout()
    fig.savefig(out / "05-p95-per-fase.png", dpi=140)
    plt.close(fig)


def fig_versions(out):
    vers = list(ED_BY_VERSION)
    data = {v: load(ED_BY_VERSION[v]) for v in vers}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 4.5))
    ll = [left_local_s(data[v]) for v in vers]
    bars = a1.bar(vers, ll, color=["#3182bd" if VERDICT[v] == "PASS" else "#bbbbbb" for v in vers])
    for b, val in zip(bars, ll):
        a1.text(b.get_x() + b.get_width() / 2, val + 3, f"{val:.1f}", ha="center", fontsize=8)
    a1.axhline(165, color="#d62728", ls=":", lw=1)
    a1.text(-0.4, 168, "batas C2 165 s", fontsize=8, color="#d62728")
    a1.set_ylim(0, 190)
    a1.set_ylabel("detik sejak request hotspot pertama")
    a1.set_title("(a) Waktu ED meninggalkan LOCAL (C2)", fontsize=9.5)
    pp = {v: per_phase(data[v]) for v in vers}
    bottom = [0] * len(vers)
    for ph, c in (("NORMAL", "#ff9896"), ("HOTSPOT", "#fdae6b"), ("RECOVERY", "#9ecae1")):
        vals = [pp[v][ph] for v in vers]
        a2.bar(vers, vals, bottom=bottom, color=c, label=ph)
        bottom = [b + x for b, x in zip(bottom, vals)]
    for i, v in enumerate(vers):
        a2.text(i, bottom[i] + 0.2, f"{VERDICT[v]}\n{pp[v]['NORMAL']}/{pp[v]['HOTSPOT']}/{pp[v]['RECOVERY']}",
                ha="center", fontsize=7.5)
    a2.set_ylim(0, max(bottom) + 3)
    a2.set_ylabel("jumlah switch")
    a2.set_title("(b) Switch per fase (ideal: 0 / 1 / ≤1)", fontsize=9.5)
    a2.legend(fontsize=8)
    fig.suptitle("Gambar 6. ED lintas versi pada pasangan r2 (trace arrival sama)", fontsize=11)
    fig.tight_layout()
    fig.savefig(out / "06-lintas-versi.png", dpi=140)
    plt.close(fig)
    return {v: (ll[i], pp[v]) for i, v in enumerate(vers)}


def fig_sweep(out):
    text = (RES / "raw-gate-replay-20261111" / "eps_raw_sweep.txt").read_text(encoding="utf-8")
    fig, ax = plt.subplots(figsize=(8, 4))
    for gate, style in (("reset", "-o"), ("block", "--s")):
        block = text.split(f"== gate={gate}")[1].split("==")[0]
        rows = re.findall(r"^\s*([0-9.]+)\s.*runs_failing=(\d+)", block, re.M)
        ax.plot([float(e) for e, _ in rows], [int(n) for _, n in rows], style, label=f"gate {gate}", ms=4)
    ax.axvspan(0.01, 0.08, color="#e5f5e0", zorder=0)
    ax.axvline(0.05, color="#3182bd", lw=1.2)
    ax.text(0.051, 2.6, "dipilih 0,05 (reset)", fontsize=8, color="#3182bd")
    ax.text(0.012, 2.85, "rentang 0 gagal (reset): 0,01–0,08", fontsize=8)
    ax.set_xlabel("eps_raw")
    ax.set_ylabel("run gagal C1–C3 (dari 12 run replay)")
    ax.set_yticks(range(4))
    ax.legend(fontsize=8)
    ax.set_title("Gambar 7. Sweep eps_raw pada replay 12 run lama (policy v4 + gate)", fontsize=10)
    fig.tight_layout()
    fig.savefig(out / "07-sweep-eps-raw.png", dpi=140)
    plt.close(fig)


METHOD_SHORT = {"ED_DIAGNOSTIC": "ED", "STATIC_LOCAL": "SL"}
PHASES3 = ("NORMAL", "HOTSPOT", "RECOVERY")


def group(cfg):
    """Pairing group: the profile, or campuran-<profile> for one profile of a split mixed run (S2)."""
    return f"campuran-{cfg['profile']}" if cfg.get("split") else cfg["profile"]


def discover(dirs):
    """{"<group> r<replication>": {"ED"|"SL": run}} plus the runs that lost to a valid repeat."""
    found, repeats, policies = {}, [], {}
    for d in dirs:
        for mf in sorted(Path(d).resolve().rglob("manifest.json")):  # controller/ and traffic/ use other names
            if not (mf.parent / "request.jsonl").is_file():
                continue  # pilot-session.sh copies manifest.json next to session notes, without the logs
            if json.loads(mf.read_text(encoding="utf-8"))["config"].get("profile") == "mixed":
                continue  # merged S2 run: judged per profile after split_mixed_run.py
            r = load(mf.parent)
            policies.setdefault(json.loads(mf.read_text(encoding="utf-8")).get("policy_sha256"), []).append(mf.parent.name)
            if len(policies) > 1:  # versions are never pooled (PROSEDUR.md 1.1)
                raise SystemExit(f"runs of more than one policy: { {k[:12]: v for k, v in policies.items()} }")
            key = (f"{group(r['cfg'])} r{r['cfg']['replication']}", METHOD_SHORT[r["cfg"]["method"]])
            old = found.get(key)
            if old is None:
                found[key] = r
                continue
            ob, nb = old["verdict"]["verdict"] == "BLOCKED", r["verdict"]["verdict"] == "BLOCKED"
            if ob == nb:
                raise SystemExit(f"two {'BLOCKED' if ob else 'valid'} runs for {key[0]} {key[1]}: "
                                 f"{old['run']} and {r['run']}; pass narrower dirs")
            keep, drop = (old, r) if nb else (r, old)
            found[key], _ = keep, repeats.append(drop)
    pairs = {}
    for (label, meth), r in found.items():
        pairs.setdefault(label, {})[meth] = r
    return dict(sorted(pairs.items(), key=lambda kv: (kv[0].rsplit(" r", 1)[0], int(kv[0].rsplit(" r", 1)[1])))), repeats


def run_row(r):
    v = r["verdict"]
    crit = v.get("criteria", {})
    sw = switches(r)
    first = next((d for d in sw if d["current_destination"] == "LOCAL" and ts(d["timestamp_utc"]) >= r["hot"]), None)
    def holds(reason):
        return {p: sum(d["reason"] == reason and d["_phase"] == p for d in r["ds"]) for p in PHASES3}
    p95 = None
    if "per_phase" in v.get("facts", {}):
        p95 = {p: v["facts"]["per_phase"][p]["streams"]["foreground"]["p95_ms"] for p in PHASES3}
    return {"run_id": r["cfg"].get("run_id", r["run"].name), "dir": str(r["run"].relative_to(ROOT)) if r["run"].is_relative_to(ROOT) else str(r["run"]),
            "method": METHOD_SHORT[r["cfg"]["method"]], "group": group(r["cfg"]), "replication": r["cfg"]["replication"],
            "verdict": v["verdict"], "invalid": v.get("invalid"),
            "failed": [k.split("_")[0] for k, c in crit.items() if not c["verdict"].startswith("PASS")],
            "switches": per_phase(r), "left_local_s": left_local_s(r),
            "hotspot_destination": first["intended_destination"] if first else None,
            "flaps": len(crit.get("C3_recovery", {}).get("flaps", [])), "raw_disagree": holds("raw_disagree"),
            "delta_abs": holds("delta_abs"), "p95_ms": p95}


def fig_multi_paths(out, pairs):
    eds = [(rep, p["ED"]) for rep, p in pairs.items() if "ED" in p]
    fig, axes = plt.subplots(len(eds), 1, figsize=(11, 1.6 * len(eds) + 1), sharex=True, squeeze=False)
    for ax, (rep, r) in zip(axes[:, 0], eds):
        shade(ax, r)
        ax.step([d["_m"] for d in r["ds"]], [SITES.index(d["effective_destination"]) for d in r["ds"]],
                where="post", color="black", lw=1.4)
        ax.set_yticks(range(3), ("L", "N", "C"))
        ax.set_ylim(-0.5, 2.5)
        row = run_row(r)
        ax.set_ylabel(str(rep), fontsize=8)
        ax.text(1.005, 0.5, f"{row['verdict']}\n{row['switches']['NORMAL']}/{row['switches']['HOTSPOT']}/"
                f"{row['switches']['RECOVERY']}", transform=ax.transAxes, fontsize=7.5, va="center")
    axes[-1, 0].set_xlabel("menit sejak awal run (L LOCAL, N NEIGHBOR, C CORE; kanan: verdict dan switch N/H/R)")
    fig.suptitle("Destinasi foreground ED per replikasi", fontsize=11)
    fig.tight_layout()
    fig.subplots_adjust(right=0.92)  # room for the verdict text right of each panel
    fig.savefig(out / "multi-paths.png", dpi=140)
    plt.close(fig)


def fig_multi_p95(out, rows_by_rep):
    reps = [rep for rep, m in rows_by_rep.items() if all(m.get(k) and m[k]["p95_ms"] for k in ("ED", "SL"))]
    if not reps:
        return
    fig, axes = plt.subplots(1, 4, figsize=(14, 4), gridspec_kw={"width_ratios": [1, 1, 1, 1.2]})
    for ax, ph in zip(axes, PHASES3):
        for rep in reps:
            sl, ed = rows_by_rep[rep]["SL"]["p95_ms"][ph], rows_by_rep[rep]["ED"]["p95_ms"][ph]
            ax.plot([0, 1], [sl, ed], "-o", color="#777", ms=4, lw=0.9)
            ax.text(1.05, ed, str(rep), fontsize=7, va="center")
        ax.set_xticks([0, 1], ["SL", "ED"])
        ax.set_xlim(-0.3, 1.4)
        ax.set_ylim(bottom=0)  # from zero: a 0.4 ms NORMAL difference must not look large
        ax.set_title(ph, fontsize=9.5)
        ax.set_ylabel("p95 foreground (ms)" if ph == "NORMAL" else "")
    deltas = [rows_by_rep[r]["SL"]["p95_ms"]["HOTSPOT"] - rows_by_rep[r]["ED"]["p95_ms"]["HOTSPOT"] for r in reps]
    axes[3].bar([str(r) for r in reps], deltas, color=["#3182bd" if x > 0 else "#d62728" for x in deltas])
    axes[3].tick_params(axis="x", labelrotation=45, labelsize=7)  # "campuran-urllc r50" labels are long
    axes[3].axhline(0, color="black", lw=0.8)
    axes[3].set_title("Δ HOTSPOT = SL − ED (ms)", fontsize=9.5)
    fig.suptitle(f"p95 foreground berpasangan ({len(reps)} pasangan valid; garis = satu pasangan)", fontsize=11)
    fig.tight_layout()
    fig.savefig(out / "multi-p95.png", dpi=140)
    plt.close(fig)


def summary_md(rows_by_rep, repeats):
    def f(x, nd=1):
        return "–" if x is None else f"{x:.{nd}f}"
    lines = ["| Grup, rep | Metode | Run | Verdict | Gagal | Switch N/H/R | Flap | Tinggalkan LOCAL (s) | Ke | "
             "HOLD delta_abs N/H/R | HOLD raw_disagree N/H/R | p95 N/H/R (ms) |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for rep, m in rows_by_rep.items():
        for meth in ("SL", "ED"):
            x = m.get(meth)
            if not x:
                lines.append(f"| {rep} | {meth} | (belum ada) | | | | | | | | | |")
                continue
            sw, da, rd, p = x["switches"], x["delta_abs"], x["raw_disagree"], x["p95_ms"]
            lines.append(f"| {rep} | {meth} | `{x['run_id']}` | {x['verdict']} | {', '.join(x['failed']) or '–'} | "
                         f"{sw['NORMAL']}/{sw['HOTSPOT']}/{sw['RECOVERY']} | {x['flaps']} | {f(x['left_local_s'])} | "
                         f"{x['hotspot_destination'] or '–'} | {da['NORMAL']}/{da['HOTSPOT']}/{da['RECOVERY']} | "
                         f"{rd['NORMAL']}/{rd['HOTSPOT']}/{rd['RECOVERY']} | "
                         + ("–" if not p else "/".join(f"{p[k]:.0f}" for k in PHASES3)) + " |")
    valid = [m for m in rows_by_rep.values() if all(m.get(k) and m[k]["verdict"] != "BLOCKED" for k in ("ED", "SL"))]
    ed_pass = sum(m["ED"]["verdict"] == "PASS" for m in valid)
    lines += ["", f"Pasangan valid (ED dan SL tidak BLOCKED): {len(valid)}. ED PASS: {ed_pass} dari {len(valid)}."]
    if repeats:
        lines += ["", "Run yang digantikan ulangan (BLOCKED): " + ", ".join(f"`{r['run'].name}`" for r in repeats) + "."]
    return "\n".join(lines) + "\n"


def multi(out, dirs):
    out.mkdir(parents=True, exist_ok=True)
    global RUNS_DATA
    pairs, repeats = discover(dirs)
    if not pairs:
        raise SystemExit("no runs found")
    rows_by_rep = {rep: {meth: run_row(r) for meth, r in p.items()} for rep, p in pairs.items()}
    (out / "summary.json").write_text(json.dumps(rows_by_rep, indent=1), encoding="utf-8")
    (out / "summary.md").write_text(summary_md(rows_by_rep, repeats), encoding="utf-8")
    fig_multi_paths(out, pairs)
    fig_multi_p95(out, rows_by_rep)
    print((out / "summary.md").read_text(encoding="utf-8"))
    print("written to", out)
    return rows_by_rep


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--multi":
        if len(sys.argv) < 4:
            raise SystemExit("usage: plot_calibration.py --multi OUT_DIR SEARCH_DIR...")
        return multi(Path(sys.argv[2]), [Path(d) for d in sys.argv[3:]])
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "docs" / "figures" / "kalibrasi-v6"
    out.mkdir(parents=True, exist_ok=True)
    global RUNS_DATA
    RUNS_DATA = {k: load(v) for k, v in RUNS.items()}
    # self-check against docs/tahap-c-plan-v6.md
    assert per_phase(RUNS_DATA["v6 ED"]) == {"NORMAL": 0, "HOTSPOT": 1, "RECOVERY": 1}
    assert per_phase(RUNS_DATA["v5 ED"]) == {"NORMAL": 0, "HOTSPOT": 1, "RECOVERY": 2}
    assert [round(x) for x in fg_p95(RUNS_DATA["v6 ED"])] == [195, 440, 229]
    assert [round(x) for x in fg_p95(RUNS_DATA["v6 SL"])] == [194, 1199, 195]
    assert round(left_local_s(RUNS_DATA["v6 ED"]), 1) == 60.0
    fig_path(out)
    fig_costs(out, "v6 ED", "02-biaya-v6-ed.png", "Gambar 2. Biaya raw dan EWMA per site, v6 ED",
              ylim=(0, 1.5), mark=(("053", "switch ke NEIGHBOR", (-30, 60)),
                                   ("089", "HOLD raw_disagree\n(kandidat CORE ditahan)", (-150, 55)),
                                   ("095", "pulang ke LOCAL", (25, 55))))
    v5 = RUNS_DATA["v5 ED"]
    rec = next((a - v5["t0"]).total_seconds() / 60 for n, a, _ in v5["plan"] if n == "RECOVERY")
    fig_costs(out, "v5 ED", "03-biaya-v5-ed-recovery.png",
              "Gambar 3. Kenapa v5 gagal C3: EWMA LOCAL tertinggal dari raw di RECOVERY (v5 ED)",
              xlim=(rec - 3, rec + 9), ylim=(0, 1.2),
              mark=(("089", "CORE→NEIGHBOR padahal raw LOCAL\nsudah termurah (0,129 vs 0,194)", (20, 60)),
                    ("096", "NEIGHBOR→LOCAL", (20, 40))))
    fig_cpu(out)
    fig_p95(out)
    vs = fig_versions(out)
    assert vs["v6.1"][1] == {"NORMAL": 0, "HOTSPOT": 1, "RECOVERY": 1}
    fig_sweep(out)
    for v, (ll, pp) in vs.items():
        print(f"{v:5} left_local={ll:.1f}s switches N/H/R={pp['NORMAL']}/{pp['HOTSPOT']}/{pp['RECOVERY']}")
    print("figures in", out)


if __name__ == "__main__":
    main()
