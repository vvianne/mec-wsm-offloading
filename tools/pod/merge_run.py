#!/usr/bin/env python3
"""Merge one Pod-form run into the single run directory evaluate.py, profile_check.py, raw_gate_replay.py and
recompute.py read (schema v2). Offline: reads two copied directories, writes a new one.

CONTROLLER_DIR  copy of /var/lib/mec-wsm/runs/<run_id> from core   (probe, cpu, decision, controller-manifest.json)
TRAFFIC_DIR     copy of ~/mec-wsm/traffic/<run_id> from gnb-2      (request, load, traffic-manifest.json)

Refuses unless both sides have intact files (sha256 and rows), the same run_id, profile, method, target config and
git commit, and every decision carries the policy hash. Rule fixed before any run: the runner stopped deciding
when the schedule ended, the Pod controller does not know the schedule, so decisions stamped at or after the end of
the last phase are left out together with their probe and cpu rows; the count is recorded in config.merge.
Usage: python -I tools/pod/merge_run.py CONTROLLER_DIR TRAFFIC_DIR OUT_DIR [--guard-file GUARD_BEFORE]...
"""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools' / 'logschema'))
import schema  # noqa: E402

CONTROLLER_KINDS, TRAFFIC_KINDS = ('probe', 'cpu', 'decision'), ('request', 'load')


def ts(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read_side(run_dir, manifest_name, kinds):
    """-> (manifest, {kind: [rows]}); every file must match the side's own manifest."""
    manifest = json.loads((run_dir / manifest_name).read_text(encoding='utf-8'))
    if set(manifest['files']) != set(kinds):
        raise ValueError(f'{manifest_name}: files must be {kinds}')
    logs = {}
    for kind in kinds:
        meta = manifest['files'][kind]
        raw = (run_dir / meta['path']).read_bytes().replace(b'\r\n', b'\n')
        if sha(raw) != meta['sha256']:
            raise ValueError(f'{run_dir.name}/{kind}: sha256 differs from {manifest_name}')
        logs[kind] = [schema.check(kind, json.loads(line)) for line in raw.decode('utf-8').splitlines()]
        if len(logs[kind]) != meta['rows']:
            raise ValueError(f'{run_dir.name}/{kind}: row count differs from {manifest_name}')
    return manifest, logs


def schedule_end(config):
    total = sum(float(item.split(':')[1]) for item in config['phase_schedule'].split(',') if item)
    return ts(config['phase_origin_utc']) + timedelta(seconds=total)


def trim_after(logs, end):
    """Leave out decisions at or after end, with their probe and cpu rows. -> dropped cycle_ids."""
    late = {d['cycle_id'] for d in logs['decision'] if ts(d['timestamp_utc']) >= end}
    for kind in CONTROLLER_KINDS:
        logs[kind] = [r for r in logs[kind] if r['cycle_id'] not in late]
    return sorted(late)


def check_pair(cm, tm, clogs):
    run, traffic = cm['run_config'], tm['config']
    problems = [f'{name}: controller {a!r} != traffic {b!r}' for name, a, b in (
        ('run_id', cm['run_id'], tm['run_id']), ('profile', run['profile'], traffic['profile']),
        ('method', run['method'], traffic['method']),
        ('target_config_sha256', cm['target_config_sha256'], traffic['target_config_sha256']),
        ('latency_signal', cm['latency_signal'], traffic['latency_signal'])) if a != b]
    if {d['policy_sha256'] for d in clogs['decision']} - {cm['policy_sha256']}:
        problems.append('a decision row carries another policy hash')
    if not traffic.get('phase_origin_utc'):
        problems.append('traffic never started (no phase_origin_utc)')
    if problems:
        raise ValueError('; '.join(problems))


def frozen(cm, tm):
    """-> (git_commit, git_dirty) as evaluate.py checks them: one commit on both sides, built from git HEAD."""
    bundle, gate = cm.get('bundle') or {}, tm['config']['pre_run_gate']
    dirty = (bundle.get('source') != 'GIT_HEAD' or bool(bundle.get('git_dirty'))
             or gate['tree_dirty_at_start'] or bool(gate['sha256_mismatch_with_head']))
    same = bundle.get('git_commit') and bundle.get('git_commit') == tm['git_commit']
    return (tm['git_commit'] if same else None), dirty


def merge(controller_dir, traffic_dir, out_dir, guard_files=()):
    cm, clogs = read_side(Path(controller_dir), 'controller-manifest.json', CONTROLLER_KINDS)
    tm, tlogs = read_side(Path(traffic_dir), 'traffic-manifest.json', TRAFFIC_KINDS)
    check_pair(cm, tm, clogs)
    traffic = tm['config']
    dropped = trim_after(clogs, schedule_end(traffic))
    logs = {**clogs, **tlogs}
    git_commit, git_dirty = frozen(cm, tm)
    config = {**traffic, 'uniform_weights': cm['weights'], 'weights': cm['weights'],
              'probe_spread_s': cm['probe_spread_s'], 'measurements': cm['measurements'],
              'run_config': cm['run_config'], 'mode': cm['mode'],
              'merge': {'controller_manifest_sha256': sha((Path(controller_dir) / 'controller-manifest.json').read_bytes()),
                        'traffic_manifest_sha256': sha((Path(traffic_dir) / 'traffic-manifest.json').read_bytes()),
                        'decisions_after_schedule_dropped': dropped, 'probe_base': cm['probe_base'],
                        'bundle': cm.get('bundle')}}
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=False)
    files = {}
    for kind in CONTROLLER_KINDS + TRAFFIC_KINDS:
        data = ''.join(json.dumps(r, allow_nan=False) + '\n' for r in logs[kind]).encode('utf-8')
        (out / f'{kind}.jsonl').write_bytes(data)
        files[kind] = {'path': f'{kind}.jsonl', 'rows': len(logs[kind]), 'sha256': sha(data)}
    guard = [{'path': str(g), 'sha256': sha(Path(g).read_bytes())} for g in guard_files]
    manifest = {
        'schema_version': schema.SCHEMA_V2, 'run_id': cm['run_id'], 'dataset_label': 'PROFILE_SVC_POD_V7',
        'started_utc': min(cm['started_utc'], tm['started_utc']), 'ended_utc': max(cm['ended_utc'], tm['ended_utc']),
        'deadline_utc': traffic['deadline_utc'], 'git_commit': git_commit, 'git_dirty': git_dirty,
        'script_sha256': {'controller': cm['script_sha256'], 'traffic': tm['script_sha256'],
                          'runner': tm['runner_sha256']},
        'config': config,
        'config_sha256': sha(json.dumps(config, sort_keys=True, separators=(',', ':')).encode()),
        'policy_sha256': cm['policy_sha256'], 'controller_sha256': cm['controller_sha256'],
        'node_conditions': {'origin': 'POD_CONTROLLER_METRICS_API'},
        'guard': {'files': guard} if guard else {'files': [], 'note': 'NOT_PROVIDED'},
        'invalid_run_criteria': schema.INVALID_RUN_CRITERIA,
        'invalid_run_events': cm['invalid_run_events'] + tm['invalid_run_events'], 'files': files}
    (out / 'manifest.json').write_text(json.dumps(schema.check('manifest', manifest), indent=2) + '\n', encoding='utf-8')
    return manifest


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('controller_dir', type=Path)
    p.add_argument('traffic_dir', type=Path)
    p.add_argument('out_dir', type=Path)
    p.add_argument('--guard-file', type=Path, action='append', default=[])
    a = p.parse_args(argv)
    m = merge(a.controller_dir, a.traffic_dir, a.out_dir, a.guard_file)
    print(f"MERGED {m['run_id']} -> {a.out_dir}: " + ', '.join(f"{k} {v['rows']}" for k, v in m['files'].items())
          + f"; dropped after schedule: {len(m['config']['merge']['decisions_after_schedule_dropped'])}")


if __name__ == '__main__':
    main()
