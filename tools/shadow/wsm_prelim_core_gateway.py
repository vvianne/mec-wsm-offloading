#!/usr/bin/env python3
"""Read-only, localhost-only K3s pod CPU snapshot gateway for isolated WSM measurements.

Run on CORE as a user whose plain `kubectl` can read pods and PodMetrics.
Supports GET /snapshot only. No Kubernetes writes.
"""
import argparse
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import subprocess
import sys
from pathlib import Path

repo_root = Path(__file__).resolve().parents[2]
if (repo_root / 'controller' / 'kubernetes_cpu.py').is_file():
    sys.path.insert(0, str(repo_root))
from controller.kubernetes_cpu import _window

DEFAULT_TARGET = Path(__file__).with_name('profile-svc-target.json')


def load_target(path):
    """Same file as the runner: (roles, namespace, container, CPU limit, capacity policy)."""
    target = json.loads(Path(path).read_text(encoding='utf-8'))
    roles = {role: (d['deployment'], d['node']) for role, d in target['destinations'].items()}
    return roles, target['namespace'], target['container'], target['cpu_limit_cores'], target['cpu_capacity_policy']


ROLES, NAMESPACE, CONTAINER, CPU_LIMIT_CORES, CPU_POLICY = load_target(DEFAULT_TARGET)


def now_utc():
    return datetime.now(timezone.utc)


def dt(text):
    return datetime.fromisoformat(str(text).replace('Z', '+00:00'))


def cpu_cores(value):
    match = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)(n|u|m)?', str(value))
    if not match:
        raise ValueError(f'unsupported Kubernetes CPU quantity {value!r}')
    number = float(match.group(1))
    return number * {'n': 1e-9, 'u': 1e-6, 'm': 1e-3, None: 1}[match.group(2)]


def kubectl(*args):
    # Staging 3 Nov: plain kubectl works for the member user; `sudo -n` returned 503.
    cmd = ['kubectl', *args]
    run = subprocess.run(cmd, text=True, capture_output=True, timeout=15)
    if run.returncode:
        raise RuntimeError(f'read-only kubectl failed: {(run.stderr or run.stdout)[-350:]}')
    return json.loads(run.stdout)


def collect():
    pods = kubectl('-n', NAMESPACE, 'get', 'pods', '-o', 'json')['items']
    metrics = kubectl('get', '--raw', f'/apis/metrics.k8s.io/v1beta1/namespaces/{NAMESPACE}/pods')['items']
    metric_by_pod = {m['metadata']['name']: m for m in metrics}
    if len(metric_by_pod) != len(metrics):
        raise ValueError('duplicate PodMetrics name')
    out = {'captured_at_utc': now_utc().isoformat(), 'namespace': NAMESPACE,
           'cpu_capacity_policy': CPU_POLICY,
           'scientific_valid': False, 'candidates': {}}
    for role, (deployment, node) in ROLES.items():
        matching = [p for p in pods if p['metadata']['name'].startswith(deployment + '-')
                    and p['status'].get('phase') == 'Running'
                    and p['spec'].get('nodeName') == node
                    and any(ref.get('kind') == 'ReplicaSet'
                            and ref.get('name', '').startswith(deployment + '-')
                            for ref in p['metadata'].get('ownerReferences', []))]
        if len(matching) != 1:
            raise ValueError(f'{role}: expected exactly one Running Pod owned by {deployment} on {node}; found {len(matching)}')
        pod = matching[0]
        if pod['metadata'].get('deletionTimestamp') or not any(
            c.get('type') == 'Ready' and c.get('status') == 'True'
            for c in pod['status'].get('conditions', [])
        ):
            raise ValueError(f'{role}: Pod not Ready')
        limits = [c.get('resources', {}).get('limits', {}).get('cpu')
                  for c in pod['spec']['containers'] if c['name'] == CONTAINER]
        if len(limits) != 1 or limits[0] is None or cpu_cores(limits[0]) != CPU_LIMIT_CORES:
            raise ValueError(f'{role}: CPU limit {limits} is not {CPU_LIMIT_CORES} core')
        pod_name = pod['metadata']['name']
        m = metric_by_pod.get(pod_name)
        if not m:
            raise ValueError(f'{role}: PodMetrics missing for {pod_name}')
        if m['metadata'].get('namespace') != NAMESPACE:
            raise ValueError(f'{role}: PodMetrics namespace mismatch')
        window_s = _window(m.get('window'))
        mc = m.get('containers', [])
        if len(mc) != 1 or mc[0]['name'] != CONTAINER:
            raise ValueError(f'{role}: unexpected metric containers: {[c.get("name") for c in mc]}')
        cpu = cpu_cores(mc[0]['usage']['cpu'])
        age = (now_utc() - dt(m['timestamp'])).total_seconds()
        # 45 s = METRICS_LAG_MAX_S of tools/tahap_c/evaluate.py; 9 Nov 2026 Metrics API ages reached 38 s
        if not 0 <= age <= 45:
            raise ValueError(f'{role}: CPU metric age {age:.2f}s outside 0..45s')
        out['candidates'][role] = {
            'deployment': deployment, 'pod_name': pod_name, 'node_name': node,
            'cpu_used_cores': cpu, 'cpu_limit_cores': CPU_LIMIT_CORES, 'cpu_metric_timestamp_utc': m['timestamp'],
            # cpu_metric_window_s is what the runner logs as cpu.jsonl window_s (null before 16 Nov 2026)
            'cpu_metric_window': m['window'], 'cpu_metric_window_s': window_s,
            'cpu_metric_age_at_capture_s': round(age, 3)
        }
    out['completed_at_utc'] = now_utc().isoformat()
    return out


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != '/snapshot':
            self.send_error(404)
            return
        try:
            body = json.dumps(collect()).encode('utf-8')
            code = 200
        except Exception as exc:
            body = json.dumps({'error': str(exc)}).encode('utf-8')
            code = 503
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print(f'[READ_ONLY] {self.client_address[0]} ' + fmt % args, flush=True)


def main():
    p = argparse.ArgumentParser()
    global ROLES, NAMESPACE, CONTAINER, CPU_LIMIT_CORES, CPU_POLICY
    p.add_argument('--port', type=int, default=18764)
    p.add_argument('--target-config', type=Path, default=DEFAULT_TARGET)
    a = p.parse_args()
    ROLES, NAMESPACE, CONTAINER, CPU_LIMIT_CORES, CPU_POLICY = load_target(a.target_config)
    if not 1024 <= a.port <= 65535:
        p.error('port invalid')
    server = ThreadingHTTPServer(('127.0.0.1', a.port), Handler)
    print(f'CORE READ-ONLY CPU GATEWAY: http://127.0.0.1:{a.port}/snapshot', flush=True)
    print('No Kubernetes writes. Ctrl+C to stop.', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()

if __name__ == '__main__':
    main()
