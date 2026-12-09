#!/usr/bin/env python3
"""Build code ConfigMap mec-wsm-code as a JSON manifest (kubectl accepts JSON). Offline: writes one local file.

Default source is git HEAD (`git show HEAD:<path>`), so only committed code can reach the cluster and its hashes
match the repository. --worktree takes the working tree instead and is marked in BUNDLE.json (drafts and tests).
Usage: python tools/pod/build_code_configmap.py [--worktree] [OUT]
"""
import argparse
import hashlib
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT = ROOT / 'deployment' / 'mec-wsm' / 'generated' / '05-code-configmap.json'
NAME, NAMESPACE = 'mec-wsm-code', 'mec-task-offloading'  # not immutable: kubelet keeps serving an immutable ConfigMap's cached copy after a re-create
MAX_BYTES = 900_000  # ConfigMap limit is 1 MiB including metadata
FILES = (
    'controller/controller.py', 'controller/experiment_logger.py', 'controller/kubernetes_cpu.py',
    'controller/offline.py', 'controller/parameter-policy.json', 'controller/mec_dns_isolated.py',
    'integration/real_wsm_dns_detect_bridge.py', 'integration/isolated_wsm_dns_integration_test.py',
    'tools/logschema/schema.py',
    'tools/shadow/wsm_prelim_gnb2_runner.py', 'tools/shadow/wsm_prelim_core_gateway.py',
    'tools/shadow/profile-svc-target.json', 'controller/service-target.json',
    'tools/pod/unpack.py', 'tools/pod/wsm_pod_controller.py', 'tools/pod/wsm_pod_probe.py', 'tools/pod/wsm_pod_dns.py',
)


def git(*args):
    return subprocess.run(['git', *args], cwd=ROOT, capture_output=True, check=True).stdout


def build(worktree=False):
    if any('__' in rel for rel in FILES):
        raise ValueError("'__' in a path would collide with the flat key encoding")
    blobs = {rel: (ROOT / rel).read_bytes() if worktree else git('show', f'HEAD:{rel}') for rel in FILES}
    bundle = {'source': 'WORKTREE' if worktree else 'GIT_HEAD',
              'git_commit': git('rev-parse', 'HEAD').decode().strip(),
              'git_dirty': bool(git('status', '--porcelain').strip()) if worktree else False,
              'built_utc': datetime.now(timezone.utc).isoformat(),
              'files': {rel: hashlib.sha256(b).hexdigest() for rel, b in blobs.items()}}
    data = {rel.replace('/', '__'): b.decode('utf-8') for rel, b in blobs.items()}
    data['BUNDLE.json'] = json.dumps(bundle, indent=1, sort_keys=True)
    cm = {'apiVersion': 'v1', 'kind': 'ConfigMap',  # Pods read it once at start; unpack.py checks every hash
          'metadata': {'name': NAME, 'namespace': NAMESPACE, 'labels': {'app.kubernetes.io/part-of': 'mec-wsm', 'app.kubernetes.io/version': 'v8'}},
          'data': data}
    if len(json.dumps(cm).encode()) > MAX_BYTES:
        raise ValueError('code ConfigMap too large')
    return cm


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--worktree', action='store_true', help='use the working tree instead of git HEAD (draft only)')
    p.add_argument('out', nargs='?', type=Path, default=DEFAULT_OUT)
    a = p.parse_args()
    cm = build(a.worktree)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(cm, indent=1) + '\n', encoding='utf-8')
    b = json.loads(cm['data']['BUNDLE.json'])
    print(f"wrote {a.out} ({b['source']} {b['git_commit'][:12]}, {len(b['files'])} files)")


if __name__ == '__main__':
    main()
