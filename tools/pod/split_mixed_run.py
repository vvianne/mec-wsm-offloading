#!/usr/bin/env python3
"""Split one merged mixed run (scenario S2, profile 'mixed') into one single-profile run directory per profile,
so evaluate.py, evaluate_s1.py, profile_check.py and analyze_main.py judge each profile unchanged. Offline.

Per profile P, OUT_BASE/<run_id>-P/ holds:
  request   only P's rows
  load      P's foreground stream fg_P renamed 'foreground'; the other profiles' fg_* rows left out, because the
            evaluators count every non-foreground stream as background; every bg_* row kept as recorded
  decision  every row, profile 'mixed' replaced by P (one decision served all profiles; recorded under config.split)
  probe/cpu unchanged
  manifest  config with P's fg_rps, domain, workload, body_sha256 and stream_rates; files and config_sha256 recomputed
guard-after.txt and run-notes.txt are copied.
Usage: python -I tools/pod/split_mixed_run.py MERGED_RUN_DIR OUT_BASE
"""
import argparse
import hashlib
import json
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools' / 'logschema'))
import recompute  # noqa: E402
import schema  # noqa: E402

MIXED, FOREGROUND, SIDECARS = 'mixed', 'foreground', ('guard-after.txt', 'run-notes.txt')


def sha(data):
    return hashlib.sha256(data).hexdigest()


def keep_load(row, profile):
    """-> the row as profile's single-profile run sees it, or None when it is another profile's foreground."""
    if row['stream'] == f'fg_{profile}':
        return dict(row, stream=FOREGROUND)
    return None if row['stream'].startswith('fg_') else row


def split(run_dir, out_base):
    run_dir, out_base = Path(run_dir), Path(out_base)
    manifest, logs = recompute.load(run_dir)  # refuses files whose sha256 or row count differ from the manifest
    cfg = manifest['config']
    if cfg.get('profile') != MIXED or not isinstance(cfg.get('mix'), dict):
        raise ValueError(f"{run_dir.name}: not a mixed run (profile {cfg.get('profile')!r})")
    if {r['profile'] for r in logs['request']} - set(cfg['mix']):
        raise ValueError(f'{run_dir.name}: request rows of a profile outside mix')
    source_sha = sha((run_dir / 'manifest.json').read_bytes())
    outs = []
    for profile, rps in cfg['mix'].items():
        part = {
            'request': [r for r in logs['request'] if r['profile'] == profile],
            'load': [k for k in (keep_load(r, profile) for r in logs['load']) if k is not None],
            'decision': [dict(d, profile=profile) for d in logs['decision']],
            'probe': logs['probe'], 'cpu': logs['cpu']}
        rates = [dict(s, stream=FOREGROUND) if s['stream'] == f'fg_{profile}' else s
                 for s in cfg.get('stream_rates') or [] if s['stream'] == f'fg_{profile}' or not s['stream'].startswith('fg_')]
        config = {**cfg, 'profile': profile, 'fg_rps': rps, 'domain': cfg['domain'][profile],
                  'workload': cfg['workload'][profile], 'body_sha256': cfg['body_sha256'][profile], 'stream_rates': rates,
                  'split': {'from_run_dir': run_dir.name, 'from_manifest_sha256': source_sha, 'profile': profile,
                            'decision_profile_was': MIXED, 'other_foreground_left_out': sorted(
                                f'fg_{p}' for p in cfg['mix'] if p != profile)}}
        out = out_base / f'{run_dir.name}-{profile}'
        out.mkdir(parents=True, exist_ok=False)
        files = {}
        for kind in manifest['files']:
            data = ''.join(json.dumps(schema.check(kind, r), allow_nan=False) + '\n' for r in part[kind]).encode('utf-8')
            (out / f'{kind}.jsonl').write_bytes(data)
            files[kind] = {'path': f'{kind}.jsonl', 'rows': len(part[kind]), 'sha256': sha(data)}
        new = {**manifest, 'config': config, 'files': files,
               'config_sha256': sha(json.dumps(config, sort_keys=True, separators=(',', ':')).encode())}
        (out / 'manifest.json').write_text(json.dumps(schema.check('manifest', new), indent=2) + '\n', encoding='utf-8')
        for name in SIDECARS:
            if (run_dir / name).is_file():
                shutil.copyfile(run_dir / name, out / name)
        outs.append(out)
    return outs


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('run_dir', type=Path)
    p.add_argument('out_base', type=Path)
    a = p.parse_args(argv)
    for out in split(a.run_dir, a.out_base):
        m = json.loads((out / 'manifest.json').read_text(encoding='utf-8'))
        print(f"SPLIT {out}: " + ', '.join(f"{k} {v['rows']}" for k, v in m['files'].items()))


if __name__ == '__main__':
    main()
