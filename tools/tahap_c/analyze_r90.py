#!/usr/bin/env python3
"""Main-experiment analysis of the ratio-90 design: Static Local vs WSM per (profile, scenario). Offline.

Same statistics as analyze_main.py (Delta = SL - WSM per pair, median, 95 % BCa CI, exact two-sided Wilcoxon,
Holm), reused from it. Differences, because S1 and S2 share profiles and the hotspot level:
- a pair's key is (profile, scenario, replication): scenario S2 = a split of a mixed run (config.split), else S1;
- a merged mixed run (profile 'mixed') is skipped, its split per-profile runs stand for it;
- Holm runs within each scenario, not across both. From the 27 Nov amendment (B3) S1 tests URLLC only, so its
  family is one test (p Holm = p Wilcoxon); S1 mMTC/eMBB (r100-r102) keep their rows, descriptive (p Holm None).
  S2 stays one family over its 3 profiles.
--validity paired-sl (default, rule S1) or per-run, as in analyze_main.py.
Run: python tools/tahap_c/analyze_r90.py [--validity paired-sl|per-run] OUT_DIR SEARCH_DIR...   (not -I: matplotlib)
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import analyze_main as am  # noqa: E402

pc = am.pc


def scenario(cfg):
    return "S2" if cfg.get("split") else "S1"


def discover(dirs, validity):
    """analyze_main.discover with the key (profile, scenario, replication) and merged mixed runs left out."""
    found, policies, skipped = {}, set(), []
    for d in dirs:
        for mf in sorted(Path(d).resolve().rglob("manifest.json")):
            if not (mf.parent / "request.jsonl").exists():
                continue
            if any("void" in part.lower() for part in mf.parts):
                skipped.append(str(mf.parent))
                continue
            m = json.loads(mf.read_text(encoding="utf-8"))
            c = m["config"]
            if c["profile"] == "mixed":  # judged through its split
                continue
            policies.add(m["policy_sha256"])
            if len(policies) > 1:
                raise SystemExit(f"runs of more than one policy under {dirs}")
            found.setdefault((c["profile"], scenario(c), c["replication"]), {}).setdefault(
                pc.METHOD_SHORT[c["method"]], []).append(mf.parent)
    pairs, repeats = {}, []
    for key, by in sorted(found.items()):
        sl, rest = am.pick([am.judged(p, validity) for p in by.get("SL", [])], key + ("SL",)) if by.get("SL") else (None, [])
        repeats += rest
        sl_ok = sl and sl["verdict"]["verdict"] != "BLOCKED"
        vf = sl["run"] if validity == "paired-sl" and sl_ok else None
        ed, rest = am.pick([am.judged(p, validity, vf) for p in by.get("ED", [])], key + ("ED",)) if by.get("ED") else (None, [])
        repeats += rest
        pairs[key] = {"SL": sl, "ED": ed}
    return pairs, repeats, skipped


S1_TESTED = ("urllc",)  # amendment 27 Nov 2026 B3 (docs/draf/amandemen-freeze-s1-urllc-20261127.md)


def restrict_holm(part, level):
    """In an S1 group ('S1' or 'S1 x<k>') only S1_TESTED profiles form the Holm family; the rest get p_holm None."""
    if level.split()[0] != "S1":
        return part
    for metric in {s["metric"] for s in part}:
        fam = [s for s in part if s["metric"] == metric and s["profile"] in S1_TESTED]
        for s in part:
            if s["metric"] == metric and s["profile"] not in S1_TESTED:
                s["p_holm"] = None
        for s, p in zip(fam, am.holm([s["wilcoxon_p"] for s in fam])):
            s["p_holm"] = p
    return part


def summarise(rows):
    """analyze_main.summarise per scenario, so each scenario is its own Holm family (S1: URLLC only)."""
    return [s for sc in sorted({r["level"] for r in rows})
            for s in restrict_holm(am.summarise([r for r in rows if r["level"] == sc]), sc)]


def summary_md(rows, summary, repeats, skipped, validity):
    text = am.summary_md(rows, summary, repeats, skipped, validity)
    for sc in ("S1", "S2"):  # analyze_main prints a hotspot level as "65 %"; here the column is the scenario
        text = text.replace(f"| {sc} % |", f"| {sc} |")
    return text.replace("Keluarga Holm: semua level; level lain deskriptif (p Holm –).",
                        "Keluarga Holm: per skenario. S1: hanya URLLC (satu uji, p Holm = p Wilcoxon); "
                        "S1 mMTC/eMBB deskriptif (p Holm –). S2: 3 profil.").replace(
        "| Profil | Level |", "| Profil | Skenario |").replace(
        "p Holm: koreksi atas semua kondisi (profil × level) pada metrik yang sama.",
        "p Holm: S1 tanpa koreksi (satu uji, URLLC); S2 koreksi atas 3 profil, per metrik.")


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    validity = "paired-sl"
    if "--validity" in args:
        i = args.index("--validity")
        validity = args[i + 1]
        del args[i:i + 2]
    if validity not in ("per-run", "paired-sl") or len(args) < 2:
        raise SystemExit("usage: analyze_r90.py [--validity paired-sl|per-run] OUT_DIR SEARCH_DIR...")
    am.self_check()
    out = Path(args[0])
    out.mkdir(parents=True, exist_ok=True)
    pairs, repeats, skipped = discover([Path(d) for d in args[1:]], validity)
    if not pairs:
        raise SystemExit("no runs found")
    rows = [am.pair_row(k, p) for k, p in pairs.items()]  # key[1] (scenario) lands in the 'level' column
    summary = summarise(rows)
    am.write_csv(out / "pairs.csv", rows)
    am.write_csv(out / "summary.csv", summary)
    (out / "summary.md").write_text(summary_md(rows, summary, repeats, skipped, validity), encoding="utf-8")
    am.figures(out, pairs)
    print("written to", out)
    return rows, summary


if __name__ == "__main__":
    main()
