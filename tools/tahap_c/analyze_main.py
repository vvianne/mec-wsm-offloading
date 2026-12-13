#!/usr/bin/env python3
"""Main-experiment analysis: Static Local vs ED per (profile, hotspot level); the unit of analysis is a run pair.

Offline, reads results/ only. Finds every run directory (manifest.json next to request.jsonl: runner layout
runs/<run_id>/ and Pod layout <run_id>/run/) under each SEARCH_DIR (a path part containing "void" is skipped:
operator-voided runs), evaluates every run in memory with the frozen evaluators, and pairs
ED_DIAGNOSTIC with STATIC_LOCAL by (profile, HOTSPOT share, replication). A pair counts only when both runs are
valid (not BLOCKED); a BLOCKED run loses to a valid repeat of the same key. Runs of more than one policy are never
pooled. Per group and metric (foreground p95 and SLO-violation % per phase) it reports
Delta = SL - ED per pair, median Delta, 95 % BCa bootstrap CI and the exact two-sided Wilcoxon signed-rank p
(docs/rencana-eksperimen-utama-draf.md section analysis).

--validity paired-sl  main rule S1 (tahap-c-v8.1, evaluate_s1.py): an ED run's V5/V6 are judged on its SL pair
--validity per-run    sensitivity: every run judged alone with the unchanged evaluate.py (tahap-c-v8)
--holm-levels 65      Holm family = the 3 profiles at 65 %; 90 % stays descriptive (prereg section 6)

Main experiment (docs/praregistrasi-eksperimen-utama.md section 6):
  python tools/tahap_c/analyze_main.py --validity paired-sl --holm-levels 65 results/main/analysis/s1 results/main/runs
  python tools/tahap_c/analyze_main.py --validity per-run   --holm-levels 65 results/main/analysis/per-run results/main/runs
     (not -I: matplotlib may live in user site)
Writes pairs.csv, summary.csv, summary.md and per group <profile>-<level>/multi-p95.png, multi-paths.png.
"""
import csv, json, random, statistics, sys
from pathlib import Path
from statistics import NormalDist

sys.path.insert(0, str(Path(__file__).resolve().parent))
import evaluate as ev  # noqa: E402
import evaluate_s1 as s1  # noqa: E402
import plot_calibration as pc  # noqa: E402
import profile_check  # noqa: E402

PHASES3 = pc.PHASES3
BOOTSTRAP_B = 10000
BOOTSTRAP_SEED = 20261118


def wilcoxon_exact(d):
    """Two-sided exact signed-rank p over all 2^n sign flips; zero differences dropped, ties get average ranks."""
    d = [x for x in d if x != 0]
    n = len(d)
    if n == 0:
        return None
    if n > 20:  # shortcut: 2^n enumeration, fine for R <= 20 pairs per group; use a normal approximation above
        raise ValueError(f"{n} pairs: exact enumeration too slow")
    order = sorted(range(n), key=lambda i: abs(d[i]))
    ranks, i = [0.0] * n, 0
    while i < n:
        j = i
        while j + 1 < n and abs(d[order[j + 1]]) == abs(d[order[i]]):
            j += 1
        for k in range(i, j + 1):
            ranks[order[k]] = (i + j) / 2 + 1
        i = j + 1
    mid = n * (n + 1) / 4
    obs = abs(sum(r for r, x in zip(ranks, d) if x > 0) - mid)
    hits = sum(abs(sum(r for k, r in enumerate(ranks) if mask >> k & 1) - mid) >= obs - 1e-9 for mask in range(1 << n))
    return hits / (1 << n)


def bca_ci(d, alpha=0.05, b=BOOTSTRAP_B, seed=BOOTSTRAP_SEED):
    """95 % BCa bootstrap CI of the median; None when n < 3 or the bootstrap is degenerate."""
    n = len(d)
    if n < 3:
        return None
    theta, rng = statistics.median(d), random.Random(seed)
    boots = sorted(statistics.median(rng.choices(d, k=n)) for _ in range(b))
    below = (sum(x < theta for x in boots) + 0.5 * sum(x == theta for x in boots)) / b
    if not 0 < below < 1:
        return None
    nd = NormalDist()
    z0 = nd.inv_cdf(below)
    jack = [statistics.median(d[:i] + d[i + 1:]) for i in range(n)]
    jm = sum(jack) / n
    den = 6 * sum((jm - j) ** 2 for j in jack) ** 1.5
    acc = sum((jm - j) ** 3 for j in jack) / den if den else 0.0

    def bound(z):
        return boots[min(b - 1, max(0, int(nd.cdf(z0 + (z0 + z) / (1 - acc * (z0 + z))) * b)))]
    return bound(nd.inv_cdf(alpha / 2)), bound(nd.inv_cdf(1 - alpha / 2))


def holm(ps):
    """Holm step-down adjusted p, same order as ps; None stays None."""
    idx = sorted((i for i, p in enumerate(ps) if p is not None), key=lambda i: ps[i])
    out, run_max = [None] * len(ps), 0.0
    for k, i in enumerate(idx):
        run_max = max(run_max, min(1.0, (len(idx) - k) * ps[i]))
        out[i] = run_max
    return out


def hot_level(cfg):
    return int(float(dict(x.split(":") for x in cfg["hot_share"].split(","))["HOTSPOT"]))


def slo_violation_pct(run, cfg):
    """profile_check's definition (failed or over slo_ms); None for runs recorded before slo_ms was set (v7 r32, r42)."""
    rows = [json.loads(x) for x in (run / "request.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()]
    by = profile_check.slo_by_phase({"request": rows}, (cfg.get("workload") or {}).get("slo_ms"))
    return {ph: by[ph].get("violation_pct") for ph in PHASES3}


def judged(run_dir, validity, validity_run=None):
    """paired-sl: evaluate_s1 (validity_run = the SL pair for ED, None for SL, then identical to evaluate.py)."""
    r = pc.load(run_dir)
    v = s1.evaluate(run_dir, validity_run=validity_run) if validity == "paired-sl" else ev.evaluate(run_dir)
    r["verdict"] = {"run_id": r["cfg"].get("run_id", run_dir.name), **v}
    return r


def pick(runs, key):
    """The one valid run of a key; a BLOCKED one only when no valid run exists."""
    valid = [r for r in runs if r["verdict"]["verdict"] != "BLOCKED"]
    if len(valid) > 1:
        raise SystemExit(f"two valid runs for {key}: {[str(r['run']) for r in valid]}; pass narrower dirs")
    return (valid or runs)[0], [r for r in runs if r is not (valid or runs)[0]]


def discover(dirs, validity):
    found, policies, skipped = {}, set(), []
    for d in dirs:
        for mf in sorted(Path(d).resolve().rglob("manifest.json")):
            if not (mf.parent / "request.jsonl").exists():  # controller-/traffic-manifest halves are named apart
                continue
            if any("void" in part.lower() for part in mf.parts):
                skipped.append(str(mf.parent))
                continue
            m = json.loads(mf.read_text(encoding="utf-8"))
            policies.add(m["policy_sha256"])
            if len(policies) > 1:  # versions are never pooled (PROSEDUR.md 1.1)
                raise SystemExit(f"runs of more than one policy under {dirs}")
            c = m["config"]
            found.setdefault((c["profile"], hot_level(c), c["replication"]), {}).setdefault(
                pc.METHOD_SHORT[c["method"]], []).append(mf.parent)
    pairs, repeats = {}, []
    for key, by in sorted(found.items()):
        sl, rest = pick([judged(p, validity) for p in by.get("SL", [])], key + ("SL",)) if by.get("SL") else (None, [])
        repeats += rest
        sl_ok = sl and sl["verdict"]["verdict"] != "BLOCKED"
        vf = sl["run"] if validity == "paired-sl" and sl_ok else None
        ed, rest = pick([judged(p, validity, vf) for p in by.get("ED", [])], key + ("ED",)) if by.get("ED") else (None, [])
        repeats += rest
        pairs[key] = {"SL": sl, "ED": ed}
    return pairs, repeats, skipped


def pair_row(key, p):
    row = {"profile": key[0], "level": key[1], "replication": key[2]}
    for meth in ("SL", "ED"):
        r = p[meth]
        if r is None:
            row[f"{meth}_run"] = row[f"{meth}_verdict"] = None
            continue
        x = pc.run_row(r)
        row.update({f"{meth}_run": r["verdict"]["run_id"], f"{meth}_verdict": x["verdict"], f"{meth}_plan": r["verdict"].get("plan_version"),
                    f"{meth}_invalid": "; ".join(x["invalid"] or [])})
        if x["p95_ms"]:
            slo = slo_violation_pct(r["run"], r["cfg"])
            for ph in PHASES3:
                row[f"{meth}_p95_{ph}"] = x["p95_ms"][ph]
                row[f"{meth}_slo_{ph}"] = slo[ph]
        if meth == "ED":
            row.update(ED_failed=",".join(x["failed"]), ED_left_local_s=x["left_local_s"],
                       ED_hot_dest=x["hotspot_destination"], ED_flaps=x["flaps"],
                       ED_switches="/".join(str(x["switches"][ph]) for ph in PHASES3))
    row["valid"] = all(row.get(f"{m}_verdict") not in (None, "BLOCKED") for m in ("SL", "ED"))
    for metric in ("p95", "slo"):
        for ph in PHASES3:
            a, b = row.get(f"SL_{metric}_{ph}"), row.get(f"ED_{metric}_{ph}")
            row[f"delta_{metric}_{ph}"] = a - b if row["valid"] and None not in (a, b) else None
    return row


def summarise(rows, holm_levels=None):
    """holm_levels: hotspot levels in the Holm family (None = all); other levels get p_holm None (descriptive)."""
    out = []
    groups = sorted({(r["profile"], r["level"]) for r in rows})
    for prof, lvl in groups:
        g = [r for r in rows if (r["profile"], r["level"]) == (prof, lvl) and r["valid"]]
        ed_pass = sum(r["ED_verdict"] == "PASS" for r in g)
        for metric in ("p95", "slo"):
            for ph in PHASES3:
                d = [r[f"delta_{metric}_{ph}"] for r in g if r[f"delta_{metric}_{ph}"] is not None]
                med = lambda k: statistics.median([r[k] for r in g]) if g else None  # noqa: E731
                ci = bca_ci(d)
                out.append({"profile": prof, "level": lvl, "metric": f"{metric}_{ph}", "n_pairs": len(d),
                            "median_SL": med(f"SL_{metric}_{ph}"), "median_ED": med(f"ED_{metric}_{ph}"),
                            "median_delta": statistics.median(d) if d else None,
                            "ci95_lo": ci[0] if ci else None, "ci95_hi": ci[1] if ci else None,
                            "wilcoxon_p": wilcoxon_exact(d), "ED_pass": f"{ed_pass}/{len(g)}"})
    # Holm over every condition (profile x level) tested on the same metric (bab-3-metodologi 3.10);
    # --holm-levels limits the family to the confirmatory levels (docs/keputusan-peneliti-20261119.md K4)
    for s in out:
        s["p_holm"] = None
    for metric in {s["metric"] for s in out}:
        fam = [s for s in out if s["metric"] == metric and (holm_levels is None or s["level"] in holm_levels)]
        for s, p in zip(fam, holm([s["wilcoxon_p"] for s in fam])):
            s["p_holm"] = p
    return out


def write_csv(path, rows):
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)


def summary_md(rows, summary, repeats, skipped, validity, holm_levels=None):
    f = lambda x, nd=1: "–" if x is None else f"{x:.{nd}f}"  # noqa: E731
    fam = "semua level" if holm_levels is None else "level " + ", ".join(f"{x} %" for x in sorted(holm_levels))
    lines = [f"Aturan validitas: `{validity}`. Satuan analisis: pasangan run. Δ = SL − ED (positif = ED lebih baik). "
             f"Keluarga Holm: {fam}; level lain deskriptif (p Holm –).", "",
             "## Pasangan", "",
             "| Profil | Level | Rep | SL | ED | Valid | ED gagal | Tinggalkan LOCAL (s) | p95 HOTSPOT SL/ED (ms) | SLO HOTSPOT SL/ED (%) |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        lines.append(f"| {r['profile']} | {r['level']} % | {r['replication']} | {r['SL_verdict']} | {r['ED_verdict']} | "
                     f"{'ya' if r['valid'] else 'tidak'} | {r.get('ED_failed') or '–'} | {f(r.get('ED_left_local_s'))} | "
                     f"{f(r.get('SL_p95_HOTSPOT'), 0)}/{f(r.get('ED_p95_HOTSPOT'), 0)} | "
                     f"{f(r.get('SL_slo_HOTSPOT'))}/{f(r.get('ED_slo_HOTSPOT'))} |")
    lines += ["", "## Ringkasan per grup", "",
              "| Profil | Level | Metrik | n | median SL | median ED | median Δ | CI 95 % BCa | Wilcoxon p | p Holm | ED PASS |",
              "|---|---|---|---|---|---|---|---|---|---|---|"]
    for s in summary:
        ci = "–" if s["ci95_lo"] is None else f"[{s['ci95_lo']:.1f}, {s['ci95_hi']:.1f}]"
        lines.append(f"| {s['profile']} | {s['level']} % | {s['metric']} | {s['n_pairs']} | {f(s['median_SL'])} | "
                     f"{f(s['median_ED'])} | {f(s['median_delta'])} | {ci} | {f(s['wilcoxon_p'], 3)} | {f(s['p_holm'], 3)} | {s['ED_pass']} |")
    lines += ["", "CI butuh n ≥ 3 pasangan valid. Wilcoxon dua sisi exact: p minimum 0,0625 untuk n = 5 dan 0,031 untuk n = 6. p Holm: koreksi atas semua kondisi (profil × level) pada metrik yang sama."]
    for r in rows:
        for m in ("SL", "ED"):
            if r.get(f"{m}_invalid"):
                lines.append(f"- BLOCKED {r['profile']} {r['level']} % r{r['replication']} {m}: {r[f'{m}_invalid']}")
    if repeats:
        lines.append("- Run yang digantikan ulangan: " + ", ".join(f"`{r['verdict']['run_id']}`" for r in repeats))
    if skipped:
        lines.append("- Dilewati (void): " + ", ".join(f"`{Path(s).name}`" for s in skipped))
    return "\n".join(lines) + "\n"


def figures(out, pairs):
    for prof, lvl in sorted({k[:2] for k in pairs}):
        sub = out / f"{prof}-{lvl}"
        sub.mkdir(parents=True, exist_ok=True)
        grp = {k[2]: p for k, p in pairs.items() if k[:2] == (prof, lvl)}
        valid = {f"r{rep}": {m: pc.run_row(p[m]) for m in ("SL", "ED")} for rep, p in grp.items()
                 if all(p[m] and p[m]["verdict"]["verdict"] != "BLOCKED" for m in ("SL", "ED"))}
        pc.fig_multi_p95(sub, valid)
        eds = {f"r{rep}": {"ED": p["ED"]} for rep, p in grp.items() if p["ED"]}
        if eds:
            pc.fig_multi_paths(sub, eds)


def self_check():
    assert wilcoxon_exact([1, 2, 3, 4, 5, 6]) == 2 / 64 and wilcoxon_exact([1, 2, 3, 4, 5]) == 2 / 32
    assert wilcoxon_exact([3, -1, 2]) == wilcoxon_exact([-3, 1, -2]) and wilcoxon_exact([0, 0]) is None
    lo, hi = bca_ci([float(x) for x in range(1, 21)])
    assert lo < 10.5 < hi and bca_ci([1.0, 2.0]) is None
    assert holm([0.01, None, 0.04, 0.03]) == [0.03, None, 0.06, 0.06]
    # a level outside --holm-levels stays out of the family: m = 3 at 65 %, not 6
    rows = [{"profile": p, "level": lvl, "valid": True, "ED_verdict": "PASS",
             **{f"{m}_{k}_{ph}": 1.0 for m in ("SL", "ED") for k in ("p95", "slo") for ph in PHASES3},
             **{f"delta_{k}_{ph}": float(i + 1) for k in ("p95", "slo") for ph in PHASES3}}
            for p in ("embb", "mmtc", "urllc") for lvl in (65, 90) for i in range(7)]
    one = [s for s in summarise(rows, {65}) if s["metric"] == "p95_HOTSPOT"]
    assert all(s["p_holm"] is None for s in one if s["level"] == 90)
    assert all(abs(s["p_holm"] - 3 * 2 / 2 ** 7) < 1e-12 for s in one if s["level"] == 65)


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    validity = "paired-sl"  # main rule S1; per-run is the sensitivity analysis
    if "--validity" in args:
        i = args.index("--validity")
        validity = args[i + 1]
        del args[i:i + 2]
    holm_levels = None
    if "--holm-levels" in args:  # e.g. --holm-levels 65
        i = args.index("--holm-levels")
        holm_levels = {int(x) for x in args[i + 1].split(",")}
        del args[i:i + 2]
    if validity not in ("per-run", "paired-sl") or len(args) < 2:
        raise SystemExit("usage: analyze_main.py [--validity paired-sl|per-run] [--holm-levels 65[,90]] "
                         "OUT_DIR SEARCH_DIR...")
    self_check()
    out = Path(args[0])
    out.mkdir(parents=True, exist_ok=True)
    pairs, repeats, skipped = discover([Path(d) for d in args[1:]], validity)
    if not pairs:
        raise SystemExit("no runs found")
    rows = [pair_row(k, p) for k, p in pairs.items()]
    summary = summarise(rows, holm_levels)
    write_csv(out / "pairs.csv", rows)
    write_csv(out / "summary.csv", summary)
    (out / "summary.md").write_text(summary_md(rows, summary, repeats, skipped, validity, holm_levels),
                                    encoding="utf-8")
    figures(out, pairs)
    print("written to", out)  # summary.md holds the tables; a cp1252 console cannot print its Δ
    return rows, summary


if __name__ == "__main__":
    main()
