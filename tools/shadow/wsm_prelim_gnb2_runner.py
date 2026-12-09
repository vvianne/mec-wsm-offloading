#!/usr/bin/env python3
"""Real metric WSM -> cost EWMA -> original stabilization -> isolated DNS -> profile-svc POST /task.

Runs only on gNB2. Requires SSH-forwarded CORE localhost read-only gateway.
Each WSM cycle has a fresh CPU snapshot and its own HTTP /health measurements;
request rows reference the cycle decision, never re-label a direct baseline request.
CPU reference: profile-svc pod limit, 1 core on every site (the gateway refuses anything else).

Traffic: open-loop Poisson streams from this host (not from UEs). The measured foreground has a constant rate
and follows the isolated DNS route. Background load is pinned to all three sites; a hotspot only changes its
split (equal shares in NORMAL, most of it on the hot site in HOTSPOT), so the total offered load stays the same.
With --fg-source-ip only the measured foreground leaves through the UE PDU session (uesimtun0); /health probes,
background load and DNS stay on this host.
"""
from __future__ import annotations
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import heapq
import ipaddress
import json
import math
import os
from pathlib import Path
import random
import socket
import statistics
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from urllib.request import urlopen
from urllib.error import HTTPError

def gateway_snapshot(url):
    try:
        with urlopen(url, timeout=25) as reply:
            return json.load(reply)
    except HTTPError as exc:
        try:
            reason = json.load(exc).get('error', 'unknown gateway error')
        except (ValueError, AttributeError):
            reason = 'unreadable gateway error'
        raise ValueError(f'CORE CPU gateway HTTP {exc.code}: {reason}') from exc

HOME = Path.home()
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if not (PROJECT_ROOT / 'controller' / 'controller.py').is_file():
    PROJECT_ROOT = HOME / 'skripsi-offloading-mec'
sys.path.insert(0, str(PROJECT_ROOT))
integration_dir = PROJECT_ROOT / 'integration'
if integration_dir.is_dir():
    sys.path.insert(0, str(integration_dir))
script_dir = Path(__file__).resolve().parent
sys.path = [entry for entry in sys.path if Path(entry or '.').resolve() != script_dir]
from controller import controller as wsm
from controller.experiment_logger import append_event
sys.path.append(str(script_dir))
import real_wsm_dns_detect_bridge as bridge
sys.path.append(str(PROJECT_ROOT / 'tools' / 'logschema'))
import schema as logschema  # schema v1, docs/log-schema.md

DESTS = ('LOCAL', 'NEIGHBOR', 'CORE')
DEFAULT_TARGET = Path(__file__).with_name('profile-svc-target.json')
LATENCY_DEFINITIONS = {
    'health': 'median time_total_ms of health_samples GET /health (new TCP connection)',
    'app_probe': 'median time_total_ms of health_samples task requests with the run workload (new TCP connection)',
    # network RTT estimate; the handshake is answered by the kernel, so app queueing stays out (min drops jitter)
    'tcp_connect_min': 'minimum time_connect_ms (TCP handshake) of health_samples GET /health probes (new TCP connection)',
}


def load_target(path):
    """The one place for hosts, port, endpoints and workload profiles (read by this runner and the CPU gateway)."""
    target = json.loads(Path(path).read_text(encoding='utf-8'))
    if set(target['destinations']) != set(DESTS):
        raise SystemExit(f"STOP: target config destinations must be {DESTS}")
    if target['latency_signal'] not in LATENCY_DEFINITIONS:
        raise SystemExit(f"STOP: latency_signal must be one of {tuple(LATENCY_DEFINITIONS)}")
    spread = target.setdefault('probe_spread_s', 0)  # absent = old back-to-back probes
    if type(spread) not in (int, float) or not 0 <= spread <= wsm.INTERVAL - 2:
        raise SystemExit(f'STOP: probe_spread_s must be 0..{wsm.INTERVAL - 2} (CPU snapshot and decision need ~1 s)')
    return target


def latency_definition(target):
    """Text logged with every decision; it changes whenever the probe timing changes."""
    text = LATENCY_DEFINITIONS[target['latency_signal']]
    if target['probe_spread_s']:
        text += f", spread evenly over {target['probe_spread_s']} s with destinations interleaved"
    return text


CPU_ORIGIN = 'METRICS_API_VIA_CORE_GATEWAY'
# Source, timestamp meaning and unit of every measured field; copied into manifest config.measurements.
MEASUREMENTS = {
    'rtt': {
        'file': 'probe.jsonl',
        'source': 'this host (gnb2, never the UE tunnel) opens a new TCP connection to each destination IP:port '
                  'and sends health_path (task_path for app_probe); no DNS, the URL holds the IP',
        'timestamp_utc': 'probe start, wall clock of this host',
        'duration_clock': 'time.perf_counter of this host, from connect() start',
        'units': {'time_connect_ms': 'ms, TCP handshake done', 'time_starttransfer_ms': 'ms, first response byte',
                  'time_total_ms': 'ms, response fully read', 'queue_ms': 'ms, time_starttransfer_ms - time_connect_ms',
                  'sample_age_s': 's, row write time - timestamp_utc, both on this host'},
    },
    'cpu': {
        'file': 'cpu.jsonl',
        'source': 'metrics.k8s.io PodMetrics (metrics-server) of the profile-svc container, read on CORE by '
                  'wsm_prelim_core_gateway.py (kubectl, read-only) and served over the SSH-forwarded gateway_url',
        'timestamp_utc': 'gateway reply received, wall clock of this host',
        'sample_timestamp_utc': 'end of the metrics-server averaging window, clock of the node kubelet',
        'units': {'millicores': 'mCPU, 1000 = 1 core', 'window_s': 's, metrics-server averaging window',
                  'sample_age_s': 's, timestamp_utc - sample_timestamp_utc; spans two clocks'},
    },
    'decision': {
        'file': 'decision.jsonl',
        'units': {'latency_ms': 'ms, per latency_definition', 'cpu_ratio': '1, min(millicores / 1000 / cpu_limit_cores, 1)',
                  'max_input_age_s': 's, largest cpu sample_age_s of the cycle; probe age not included'},
    },
}


def measurement_definitions(target):
    """MEASUREMENTS plus what this target sets: the latency input and the CPU reference."""
    rtt = {**MEASUREMENTS['rtt'], 'decision_input': latency_definition(target)}
    cpu = {**MEASUREMENTS['cpu'], 'origin': CPU_ORIGIN, 'cpu_limit_cores': wsm.CPU_LIMIT,
           'capacity_policy': target['cpu_capacity_policy']}
    return {'rtt': rtt, 'cpu': cpu, 'decision': MEASUREMENTS['decision']}


def probe_offsets(n_roles, samples, spread_s):
    """Start offset (s) of probe (sample i, role j): evenly spaced, roles interleaved, the first one at 0."""
    step = spread_s / (n_roles * samples)
    return [[(i * n_roles + j) * step for j in range(n_roles)] for i in range(samples)]


def apply_target(target):
    global TARGET, SERVICE_PORT, EXPECTED_IPS, EXPECTED_WORKLOADS, NAMESPACE, CPU_POLICY
    TARGET, SERVICE_PORT, NAMESPACE, CPU_POLICY = target, target['port'], target['namespace'], target['cpu_capacity_policy']
    EXPECTED_IPS = {role: d['host'] for role, d in target['destinations'].items()}
    EXPECTED_WORKLOADS = {role: (d['deployment'], d['node']) for role, d in target['destinations'].items()}


apply_target(load_target(DEFAULT_TARGET))


def iso():
    return datetime.now(timezone.utc).isoformat()


def phase_at(schedule, elapsed_s):
    # schedule: [(name, seconds)]; empty -> single label; past the end -> AFTER_SCHEDULE.
    if not schedule: return 'UNCONTROLLED_BASELINE'
    for name, seconds in schedule:
        if elapsed_s < seconds: return name
        elapsed_s -= seconds
    return 'AFTER_SCHEDULE'


def parse_schedule(text):
    try:
        return [(n.strip().upper(), float(sec)) for n, sec in (x.split(':') for x in text.split(',') if x)]
    except ValueError:
        raise SystemExit('STOP: --phase-schedule must look like NORMAL:300,HOTSPOT:480,RECOVERY:300')


def parse_dt(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def put_csv(path, fields, row):
    first = not path.exists()
    with path.open('a', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction='ignore')
        if first: writer.writeheader()
        writer.writerow(row)
        f.flush(); os.fsync(f.fileno())


def atomic_json(path, row):
    tmp = path.with_suffix('.tmp')
    with tmp.open('w', encoding='utf-8') as f:
        json.dump(row, f, indent=2); f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)


UE_DEVICE = 'uesimtun0'  # PDU embb.gnb2.testbed on gnb-2; path evidence in evidence/20261112T06*_ue_g1 and _ue_g2
SO_BINDTODEVICE = getattr(socket, 'SO_BINDTODEVICE', 25)  # Linux value; the attribute is missing on Windows


def ue_socket(source_ip):
    """TCP socket pinned to the UE tunnel: device binding plus source bind, so the kernel cannot pick a host route."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.setsockopt(socket.SOL_SOCKET, SO_BINDTODEVICE, UE_DEVICE.encode())
        s.bind((source_ip, 0))
    except BaseException:
        s.close(); raise
    return s


def ue_route_gate(source_ip):
    """Fail-closed pre-run check that sends no traffic: source_ip sits on UE_DEVICE, every destination
    routes through it, and this user may bind a socket to it. -> evidence dict for the manifest."""
    run = lambda *cmd: subprocess.run(cmd, capture_output=True, text=True, timeout=5).stdout
    addr = run('ip', '-o', '-4', 'addr', 'show', 'dev', UE_DEVICE)
    if f' {source_ip}/' not in addr:
        raise SystemExit(f'STOP: --fg-source-ip {source_ip} is not on {UE_DEVICE}: {addr.strip()!r}')
    routes = {}
    for role, ip in EXPECTED_IPS.items():
        first = (run('ip', 'route', 'get', ip, 'from', source_ip).splitlines() or [''])[0]
        if f' dev {UE_DEVICE} ' not in f'{first} ':
            raise SystemExit(f'STOP: {role} {ip} from {source_ip} does not route via {UE_DEVICE}: {first!r}')
        routes[role] = first.strip()
    try:
        ue_socket(source_ip).close()
    except OSError as exc:
        raise SystemExit(f'STOP: cannot bind a socket to {UE_DEVICE} {source_ip}: {exc}')
    return {'device': UE_DEVICE, 'source_ip': source_ip, 'address': addr.strip(), 'routes': routes}


def timed_request(ip, method, path, headers, body=b'', timeout=7, port=None, source_ip=None):
    """-> (connect_ms, starttransfer_ms, total_ms, status, payload). New TCP connection, curl-like split.
    HTTP/1.0 so the server never answers chunked. source_ip: UE foreground, a failed connect is never retried via the host."""
    t0 = time.perf_counter()
    if source_ip is None:
        s = socket.create_connection((ip, port or SERVICE_PORT), timeout=timeout)
    else:
        s = ue_socket(source_ip)
        try:
            s.settimeout(timeout); s.connect((ip, port or SERVICE_PORT))
        except BaseException:
            s.close(); raise
    try:
        t1 = time.perf_counter()
        head = f'{method} {path} HTTP/1.0\r\n' + ''.join(f'{k}: {v}\r\n' for k, v in headers.items()) + '\r\n'
        s.sendall(head.encode() + body)
        first = s.recv(1)
        t2 = time.perf_counter()
        if not first:
            raise ConnectionError('closed before first byte')
        buf, size = [first], 1
        while chunk := s.recv(65536):
            buf.append(chunk); size += len(chunk)
            if size > 2 * 1024 * 1024:
                raise ValueError('response exceeds 2 MiB')
        t3 = time.perf_counter()
    finally:
        s.close()
    head, _, payload = b''.join(buf).partition(b'\r\n\r\n')
    ms = lambda a, b: round((b - a) * 1000, 3)
    return ms(t0, t1), ms(t0, t2), ms(t0, t3), int(head.split(b' ', 2)[1]), payload


def health(role, domain, app_body=None):
    """One latency probe as a schema-v1 probe row fragment; failures are rows, never dropped.
    GET health_path by default; with app_body (latency_signal app_probe) a real task request."""
    ip, expected = EXPECTED_IPS[role], EXPECTED_WORKLOADS[role][0]
    path = TARGET['health_path'] if app_body is None else TARGET['task_path']
    row = {'timestamp_utc':iso(), 'destination':role, 'backend_id':expected,
           'url':f'http://{ip}:{SERVICE_PORT}{path}', 'time_connect_ms':None, 'time_starttransfer_ms':None,
           'time_total_ms':None, 'queue_ms':None, 'status':'ERROR', 'http_status':None, 'error':None}
    try:
        if app_body is None:
            c, st, tt, code, _ = timed_request(ip, 'GET', path, {'Host': domain.rstrip('.'), 'Connection': 'close'})
            backend = expected  # /health does not report identity
        else:
            c, st, tt, code, backend = post_task(app_body, ip, domain)
        row.update(time_connect_ms=c, time_starttransfer_ms=st, time_total_ms=tt, queue_ms=round(st - c, 3),
                   http_status=code, status='OK' if code == 200 else 'HTTP_ERROR',
                   error=None if code == 200 else f'HTTP {code}')
        if code == 200 and backend != expected:
            row.update(status='ERROR', error=f'backend_id mismatch {backend}')
    except TimeoutError as exc:
        row.update(status='TIMEOUT', error=str(exc) or 'timeout')
    except (OSError, ValueError, IndexError) as exc:
        row.update(error=f'{type(exc).__name__}: {exc}')
    return row


def post_task(body, ip, domain, source_ip=None):
    """Task request on profile-svc -> (connect, starttransfer, total, status, backend_id reported by the response)."""
    headers = {'Host': domain.rstrip('.'), 'Content-Type': 'application/json',
               'Content-Length': str(len(body)), 'Connection': 'close'}
    c, st, tt, code, payload = timed_request(ip, TARGET['task_method'], TARGET['task_path'], headers, body, timeout=15,
                                             source_ip=source_ip)
    backend = None
    if code == 200:
        parsed = json.loads(payload.decode('utf-8'))
        if not isinstance(parsed, dict) or not isinstance(parsed.get('backend_id'), str):
            raise ValueError(f'invalid /task payload: {str(parsed)[:180]}')
        backend = parsed['backend_id']
    return c, st, tt, code, backend


FOLLOW_DNS = 'DNS'


class HotspotLoad:
    """One open-loop Poisson stream: pinned to a destination, or target=FOLLOW_DNS to follow the isolated route.
    Arrivals depend only on (seed, name, rates, schedule), so WSM and Static Local receive the same trace."""

    def __init__(self, name, rate_by_phase, target, body, seed, measured=False):
        self.name, self.rate_by_phase, self.target, self.body, self.seed = name, rate_by_phase, target, body, seed
        self.measured = measured  # measured streams also write request.jsonl

    def arrivals(self, schedule):
        """(offset_s, phase, stream). Rates are constant within a phase, so each phase restarts its Poisson clock."""
        rng = random.Random(f'{self.seed}:{self.name}')
        start = 0.0
        for phase, seconds in schedule:
            rate, offset = self.rate_by_phase[phase], start
            while rate > 0:
                offset += rng.expovariate(rate)
                if offset >= start + seconds:
                    break
                yield offset, phase, self
            start += seconds


def build_streams(fg_rps, bg_total_rps, hot_share, schedule, fg_body, bg_body, seed, hot_site, other_sites):
    """Constant foreground plus background pinned per site; the non-hot share is split evenly over other_sites."""
    names = [name for name, _ in schedule]
    each = lambda n: bg_total_rps * (100 - hot_share[n]) / 100 / len(other_sites)
    return [HotspotLoad('foreground', {n: fg_rps for n in names}, FOLLOW_DNS, fg_body, seed, measured=True),
            HotspotLoad('bg_hot', {n: bg_total_rps * hot_share[n] / 100 for n in names}, hot_site, bg_body, seed),
            *(HotspotLoad(f'bg_{site.lower()}', {n: each(n) for n in names}, site, bg_body, seed) for site in other_sites)]


def merged_trace(streams, schedule):
    """All streams in time order: (index, offset_s, phase, stream)."""
    merged = heapq.merge(*(s.arrivals(schedule) for s in streams), key=lambda arrival: arrival[0])
    return ((i, *arrival) for i, arrival in enumerate(merged))


def stream_rates(streams, schedule, sent):
    """Offered and realized rate per phase per stream; realized counts arrivals by the phase they really started in."""
    return [{'stream': s.name, 'phase': name, 'seconds': seconds, 'offered_rps': s.rate_by_phase[name],
             'sent': sent[(s.name, name)], 'realized_rps': round(sent[(s.name, name)] / seconds, 4)}
            for s in streams for name, seconds in schedule]


class Traffic:
    """Sends a merged_trace(). send(i, offset, phase, stream) -> outcome.
    Stops once error rate > abort_rate after >= 30 attempts, on a DNS mismatch, or on a client bug;
    the main loop then ends the run."""

    def __init__(self, trace, send, abort_rate, schedule=()):
        self.trace, self.send, self.abort_rate, self.schedule = trace, send, abort_rate, schedule
        self.stop, self.lock = threading.Event(), threading.Lock()
        self.n = self.err = 0
        self.t0, self.sent = None, Counter()
        self.first_hotspot_utc = self.aborted = None

    def one(self, i, offset, phase, stream):
        if self.aborted:
            return
        stamp, bug = iso(), None
        started_in = phase_at(self.schedule, time.perf_counter() - self.t0)
        try:
            outcome = self.send(i, offset, phase, stream)
        except Exception as exc:  # pool futures swallow exceptions; a client bug must not leave a silent gap
            outcome, bug = 'ERROR', f'client error: {type(exc).__name__}: {exc}'
        with self.lock:
            self.n += 1
            self.sent[(stream.name, started_in)] += 1
            self.err += outcome != 'OK'
            if phase == 'HOTSPOT':
                self.first_hotspot_utc = self.first_hotspot_utc or stamp
            if not self.aborted:
                if bug:
                    self.aborted = bug
                elif outcome == 'DNS_FAIL':
                    self.aborted = f'DNS integrity failure at arrival {i}'
                elif self.n >= 30 and self.err / self.n > self.abort_rate:
                    self.aborted = f'error rate {self.err / self.n:.3f} > {self.abort_rate} after {self.n} attempts'

    def run(self, t0):
        self.t0 = t0
        with ThreadPoolExecutor(max_workers=64) as pool:
            for i, offset, phase, stream in self.trace:
                if self.stop.wait(max(0.0, t0 + offset - time.perf_counter())):
                    break
                if not self.aborted:
                    pool.submit(self.one, i, offset, phase, stream)


def collect_rtt(health_samples, domain, probe_rows, app_body=None, spread_s=0):
    """Latency probes from this host -> ({role: [probe rows]}, {role: latency input ms}).
    probe_rows collects every raw probe, also when one fails. Definition: LATENCY_DEFINITIONS, MEASUREMENTS['rtt']."""
    # spread_s > 0: back-to-back probes all landed in one busy moment of the server, so spread them over the cycle.
    probes = {role: [] for role in DESTS}
    latency = {}
    if spread_s:
        t0 = time.monotonic()
        for row_offsets in probe_offsets(len(DESTS), health_samples, spread_s):
            for role, offset in zip(DESTS, row_offsets):
                time.sleep(max(0.0, t0 + offset - time.monotonic()))  # a slow probe delays later ones, never skips them
                probes[role].append(health(role, domain, app_body))
    else:  # tahap-c-v2 pilot definition: each destination back to back
        for role in DESTS:
            probes[role] = [health(role, domain, app_body) for _ in range(health_samples)]
    for role in DESTS:
        probe_rows.extend(probes[role])
    bad = [r for role in DESTS for r in probes[role] if r['status'] != 'OK']
    if bad:
        path = TARGET['health_path'] if app_body is None else TARGET['task_path']
        raise ValueError(f"{bad[0]['destination']}: {path} {bad[0]['status']} {bad[0]['error']}")
    for role in DESTS:
        if TARGET['latency_signal'] == 'tcp_connect_min':
            latency[role] = min(s['time_connect_ms'] for s in probes[role])
        else:
            latency[role] = statistics.median(s['time_total_ms'] for s in probes[role])
    return probes, latency


def collect_cpu(gateway_url, max_age_s, cpu_rows):
    """One CORE gateway snapshot -> {role: checked CPU reading}. cpu_rows collects every raw reading,
    also when a later check fails. Definition: MEASUREMENTS['cpu']."""
    cpu = gateway_snapshot(gateway_url)
    if cpu.get('namespace') != NAMESPACE or cpu.get('scientific_valid') is not False:
        raise ValueError('invalid CORE CPU snapshot identity')
    if set(cpu.get('candidates', {})) != set(DESTS):
        raise ValueError('incomplete CORE CPU snapshot')
    if cpu.get('cpu_capacity_policy') != CPU_POLICY:
        raise ValueError('unexpected CPU capacity policy')
    readings = {}
    for role in DESTS:
        c = cpu['candidates'][role]
        if (c.get('deployment'), c.get('node_name')) != EXPECTED_WORKLOADS[role]:
            raise ValueError(f'{role}: source mapping mismatch')
        if c.get('cpu_limit_cores') != wsm.CPU_LIMIT:
            raise ValueError(f"{role}: pod CPU limit {c.get('cpu_limit_cores')} != policy {wsm.CPU_LIMIT}")
        end = parse_dt(c['cpu_metric_timestamp_utc'])
        age = (datetime.now(timezone.utc) - end).total_seconds()
        used = c.get('cpu_used_cores')
        valid = isinstance(used, (int,float)) and not isinstance(used, bool) and math.isfinite(used)
        cpu_rows.append({'timestamp_utc':iso(), 'sample_timestamp_utc':c['cpu_metric_timestamp_utc'],
                         'pod':c.get('pod_name'), 'destination':role, 'backend_id':EXPECTED_WORKLOADS[role][0],
                         'millicores':used * 1000 if valid else None, 'window_s':c.get('cpu_metric_window_s'),
                         'sample_age_s':round(age, 3), 'origin':CPU_ORIGIN})
        if not (0 <= age <= max_age_s):
            raise ValueError(f'{role}: stale CPU age {age:.3f}s > {max_age_s}')
        if not valid or used < 0:
            raise ValueError(f'{role}: invalid CPU usage')
        readings[role] = {'used_cores':used, 'cpu_age_s':round(age,3), 'end':end, 'pod_name':c['pod_name'],
                          'cpu_metric_timestamp_utc':c['cpu_metric_timestamp_utc']}
    return readings


def collect_inputs(gateway_url, health_samples, max_age_s, domain, probe_rows, cpu_rows, app_body=None, spread_s=0):
    """RTT then CPU, both raw lists filled even when this cycle ends BLOCKED; the decision needs them close in time."""
    probes, latency = collect_rtt(health_samples, domain, probe_rows, app_body, spread_s)
    readings = collect_cpu(gateway_url, max_age_s, cpu_rows)
    metrics = {}
    for role in DESTS:
        cpu = readings[role]
        skew = max(abs((cpu['end'] - parse_dt(s['timestamp_utc'])).total_seconds()) for s in probes[role])
        if skew > max_age_s:
            raise ValueError(f'{role}: CPU-HTTP timestamp skew {skew:.3f}s > {max_age_s}')
        metrics[role] = {'used_cores':cpu['used_cores'], 'cpu_age_s':cpu['cpu_age_s'],
                         'cpu_http_max_skew_s':round(skew,3), 'pod_name':cpu['pod_name'],
                         'cpu_metric_timestamp_utc':cpu['cpu_metric_timestamp_utc'],
                         # same expression as recompute.py on the logged millicores
                         'cpu_ratio_debug':min(cpu['used_cores'] * 1000 / 1000 / wsm.CPU_LIMIT, 1.0),
                         # latency input of TARGET['latency_signal']; key name kept for logs and tests
                         'http_health_median_ms': latency[role],
                         'http_health_samples':probes[role]}
    return metrics


def verify_dns(destination, domain):
    expected = EXPECTED_IPS[destination]
    udp = bridge.dns_query(domain)
    tcp = bridge.dns_query(domain, tcp=True)
    if udp != expected or tcp != expected:
        raise RuntimeError(f'isolated DNS {udp}/{tcp} != {expected} for {destination}')
    return udp


def git_value(*args):
    try:
        return subprocess.run(['git', *args], cwd=PROJECT_ROOT, capture_output=True, text=True,
                              check=True, timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def head_sha256(rel):
    """LF-normalized sha256 of a file as committed at HEAD; None when git has no such file."""
    try:
        blob = subprocess.run(['git', 'show', f'HEAD:{rel}'], cwd=PROJECT_ROOT, capture_output=True,
                              check=True, timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    return hashlib.sha256(blob.replace(b'\r\n', b'\n')).hexdigest()


def pre_run_gate(allow_dirty, target_path):
    """Every run must trace to one commit: refuse a dirty or unknown tree, or decision code that differs from HEAD.
    allow_dirty (pilots only) continues and returns what was wrong, for the manifest."""
    commit, status = git_value('rev-parse', 'HEAD'), git_value('status', '--porcelain')
    try:
        target_rel = Path(target_path).resolve().relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        target_rel = str(target_path)  # outside the repo: git has no such file, so it counts as a mismatch
    files = {'tools/shadow/wsm_prelim_gnb2_runner.py': Path(__file__),
             'controller/controller.py': PROJECT_ROOT / 'controller' / 'controller.py',
             f'controller/{wsm.POLICY_FILE}': PROJECT_ROOT / 'controller' / wsm.POLICY_FILE,
             target_rel: Path(target_path)}
    mismatch = sorted(rel for rel, path in files.items() if head_sha256(rel) != file_sha256(path))
    problems = []
    if commit is None or status is None:
        problems.append('git state unknown; run from a git checkout')
    if status:
        problems.append(f'git tree dirty, commit first:\n{status}')
    if mismatch:
        problems.append(f'sha256 differs from HEAD: {mismatch}')
    if problems and not allow_dirty:
        raise SystemExit('STOP: ' + '; '.join(problems))
    return {'allow_dirty': allow_dirty, 'head': commit, 'tree_dirty_at_start': status is None or bool(status),
            'sha256_mismatch_with_head': mismatch, 'problems': problems}


def hotspot_controlled(hot_share, bg_total_rps):
    """True only when this run's own configuration moves background load during HOTSPOT."""
    return bg_total_rps > 0 and 'HOTSPOT' in hot_share and hot_share['HOTSPOT'] != hot_share.get('NORMAL')


def workload_body(workload):
    """Task request body of one target-config workload; refuses values /task would reject."""
    limits = {'cpu_ms': 1000, 'payload_bytes': 1_000_000, 'resp_bytes': 1_000_000}
    for key, top in limits.items():
        value = workload.get(key)
        if type(value) not in (int, float) or not 0 <= value <= top:
            raise SystemExit(f'STOP: workload {key}={value!r} not set or outside 0..{top} in target config')
    task = {'profile': workload['task_profile'], 'cpu_ms': workload['cpu_ms'],
            'payload_bytes': workload['payload_bytes'], 'resp_bytes': workload['resp_bytes']}
    if workload['payload_bytes']:  # contract of /task: body >= payload_bytes
        task['pad'] = 'p' * workload['payload_bytes']
    return json.dumps(task).encode()


def file_sha256(path):
    return hashlib.sha256(Path(path).read_bytes().replace(b'\r\n', b'\n')).hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--cycles', type=int, default=10)
    p.add_argument('--health-samples', type=int, default=3)
    p.add_argument('--max-attempts', type=int, default=30)
    p.add_argument('--alpha', type=float, default=wsm.EWMA_ALPHA,
                   help='must equal the policy ewma_alpha; kept for old command lines')
    p.add_argument('--method', choices=('ED_DIAGNOSTIC', 'STATIC_LOCAL'), default='ED_DIAGNOSTIC',
                   help='STATIC_LOCAL: WSM is still computed as shadow, applied route is always LOCAL')
    p.add_argument('--phase-schedule', required=True, help='e.g. NORMAL:300,HOTSPOT:480,RECOVERY:300')
    p.add_argument('--profile', choices=wsm.PROFILES, default='urllc')
    p.add_argument('--deadline-utc', required=True, help='stop new cycles after this UTC time, e.g. 2026-11-08T15:00:00Z')
    p.add_argument('--guard-file', type=Path, action='append', default=[],
                   help='guard.sh baseline/check output to hash into manifest.json (repeatable)')
    p.add_argument('--fg-rps', type=float, required=True, help='measured foreground rate, constant in every phase')
    p.add_argument('--bg-total-rps', type=float, required=True, help='total background rate, the same in every phase')
    p.add_argument('--hot-share', required=True,
                   help='percent of background on the hot site per phase, e.g. NORMAL:33.33,HOTSPOT:90,RECOVERY:33.33')
    p.add_argument('--replication', type=int, required=True,
                   help='replication number: the WSM/Static Local pair shares it, every other replication differs')
    p.add_argument('--abort-error-rate', type=float, default=0.05)
    p.add_argument('--allow-dirty', action='store_true',
                   help='pilot only: start despite a dirty tree or code differing from HEAD; recorded in the manifest')
    p.add_argument('--target-config', type=Path, default=DEFAULT_TARGET,
                   help='hosts, port, endpoints, workload profiles, latency_signal')
    p.add_argument('--gateway-url', default='http://127.0.0.1:18764/snapshot')
    p.add_argument('--fg-source-ip', type=lambda v: str(ipaddress.IPv4Address(v)), default=None,
                   help=f'send only the measured foreground from this UE PDU address through {UE_DEVICE}; '
                        'default: from this host')
    p.add_argument('--output-base', type=Path,
                   default=HOME / 'ed-dns-isolated/results/ed-linked-preliminary')
    args = p.parse_args()
    # Supervisor decision 9 Nov: uniform 0.5/0.5 for every profile. calculate(None, ...) uses exactly those weights;
    # profiles differ by SLO threshold and traffic mix. Policy EWMA and F2 P4 tie rule stay as in policy v2.
    domain = f'{args.profile}.face.mec.local.'
    static_local = args.method == 'STATIC_LOCAL'
    schedule = parse_schedule(args.phase_schedule)
    hot_share = dict(parse_schedule(args.hot_share))
    applied_of = lambda route: 'LOCAL' if static_local else route
    apply_target(load_target(args.target_config))
    weights = wsm.weights_for_profile(None)
    if TARGET['weights'] != weights:
        p.error(f"target config weights {TARGET['weights']} != uniform policy weights {weights}")
    latency_signal = TARGET['latency_signal']
    if latency_signal != wsm.LATENCY_SIGNAL:  # lat_ref_ms of the policy is defined for one signal only
        p.error(f'target latency_signal {latency_signal} != policy latency_signal {wsm.LATENCY_SIGNAL}')
    deadline = parse_dt(args.deadline_utc)
    if deadline.tzinfo is None:
        p.error('--deadline-utc needs a timezone, e.g. Z')
    if not (1 <= args.cycles <= 200 and 1 <= args.health_samples <= 5 and args.max_attempts >= args.cycles
            and 0 < args.fg_rps <= 100 and 0 <= args.bg_total_rps <= 100 and args.replication >= 1
            and 0 < args.abort_error_rate < 1):
        p.error('invalid bounds / rate limits')
    if not schedule or any(not 0 <= hot_share.get(name, -1) <= 100 for name, _ in schedule):
        p.error('--hot-share needs a 0..100 value for every phase of --phase-schedule')
    if args.alpha != wsm.EWMA_ALPHA:
        p.error(f'--alpha {args.alpha} differs from policy ewma_alpha {wsm.EWMA_ALPHA}')
    if datetime.now(timezone.utc) >= deadline:
        p.error('deadline_utc already passed')
    if args.gateway_url != 'http://127.0.0.1:18764/snapshot':
        p.error('gateway URL must be SSH-forwarded localhost:18764')
    if bridge.HOST != '127.0.0.1' or bridge.PORT != 15353:
        raise SystemExit('STOP: isolated DNS is not on expected loopback address')
    gate = pre_run_gate(args.allow_dirty, args.target_config)
    ue_gate = ue_route_gate(args.fg_source_ip) if args.fg_source_ip else None
    workload = TARGET['workloads'][args.profile]
    body = workload_body(workload)  # task_profile is the /task label; the logs keep args.profile
    app_body = body if latency_signal == 'app_probe' else None
    background = TARGET['background']
    placed = [background['hot_site'], *background['other_sites']]
    if len(placed) < 2 or len(set(placed)) != len(placed) or not set(placed) <= set(DESTS):
        p.error('target config background needs a hot site and different other sites')
    traffic_seed = TARGET['base_seed'] + args.replication  # never the method: WSM and Static Local get the same trace
    streams = build_streams(args.fg_rps, args.bg_total_rps, hot_share, schedule, body, workload_body(background),
                            traffic_seed, background['hot_site'], background['other_sites'])
    guard_files = [{'path': str(g), 'sha256': file_sha256(g)} for g in args.guard_file]
    ping = gateway_snapshot(args.gateway_url)
    if set(ping.get('candidates', {})) != set(DESTS):
        raise SystemExit('STOP: CORE CPU gateway did not return all three candidates')
    for role in DESTS:
        candidate = ping['candidates'][role]
        if (candidate.get('deployment'), candidate.get('node_name')) != EXPECTED_WORKLOADS[role]:
            raise SystemExit(f'STOP: {role} source mapping mismatch')

    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    out = args.output_base / run_id
    if any((args.output_base / name).exists() for name in (
            '5G_MEC_ED_Preliminary_For_Alek_Latest.zip',
            '5G_MEC_ED_Linked_Preliminary_Latest.zip')):
        raise SystemExit('STOP: output base has existing Latest ZIP; choose an empty output base')
    out.mkdir(parents=True, exist_ok=False)
    started_utc = iso()
    routing = out / 'isolated-routing.txt'
    bridge.save_routing(routing, EXPECTED_IPS['LOCAL'])
    resolver_path = PROJECT_ROOT / 'controller' / 'mec_dns_isolated.py'
    if not resolver_path.is_file():
        resolver_path = HOME / 'ed-dns-isolated/mec_dns_isolated.py'
    resolver = bridge.import_resolver(resolver_path)
    resolver.HOST_ROUTES = {domain: str(routing)}
    resolver.HOST, resolver.PORT = bridge.HOST, bridge.PORT
    udp_server = resolver.ThreadingUDPServer((bridge.HOST, bridge.PORT), resolver.UDPHandler)
    try:
        tcp_server = resolver.ThreadingTCPServer((bridge.HOST, bridge.PORT), resolver.TCPHandler)
    except Exception:
        udp_server.server_close(); raise
    current = 'LOCAL'
    run_start = time.time()
    previous = None
    stabilize_state = {'pending_candidate': None, 'pending_count': 0,
                       'last_switch': time.time() - wsm.MIN_DWELL}
    metadata = {'run_id':run_id,'test_type':'REAL_METRIC_ED_DECISION_OPEN_LOOP_TASK_REQUESTS',
                'source_host':'GNB2_HOST_NOT_UE' if ue_gate is None else 'GNB2_UE_PDU_FOREGROUND_ONLY','profile':args.profile,'latency_signal':latency_signal,
                'probe_spread_s':TARGET['probe_spread_s'],
                'capacity_policy':CPU_POLICY,
                'scientific_valid':False,
                'real_hotspot_controlled':hotspot_controlled(hot_share, args.bg_total_rps),
                'shared_routing_modified':False,'dns_scope':'127.0.0.1:15353',
                'backend_identity_verified':True,
                'method':args.method,'phase_schedule':args.phase_schedule,'hot_share':args.hot_share,
                'fg_rps':args.fg_rps,'bg_total_rps':args.bg_total_rps,'replication':args.replication,
                'traffic_seed':traffic_seed,'weights_used':weights,'body_sha256':hashlib.sha256(body).hexdigest(),
                'alpha':args.alpha,'planned_cycles':args.cycles,
                'schema_v1':'probe.jsonl, cpu.jsonl, decision.jsonl, request.jsonl, load.jsonl, manifest.json',
                'note':'One real WSM decision per cycle; open-loop arrivals follow its isolated routing. No inference of superiority.'}
    atomic_json(out / 'metadata.json', metadata)
    print(f'OUTPUT DIRECTORY: {out}', flush=True)
    v1 = {k: (out / f'{k}.jsonl').open('x', encoding='utf-8')
          for k in ('probe', 'cpu', 'decision', 'request', 'load')}
    v1_rows = dict.fromkeys(v1, 0)
    invalid_events = []
    emit_lock = threading.Lock()  # hotspot worker threads also write load.jsonl

    def emit(kind, row):
        row = logschema.check(kind, {'schema_version': logschema.SCHEMA_V2, 'run_id': run_id, **row})
        with emit_lock:
            v1[kind].write(json.dumps(row, allow_nan=False) + '\n'); v1[kind].flush()
            v1_rows[kind] += 1

    def emit_inputs(cycle_id, probe_rows, cpu_rows):
        now = datetime.now(timezone.utc)
        for r in probe_rows:
            emit('probe', {**r, 'cycle_id':cycle_id, 'probe_id':uuid.uuid4().hex, 'source_site':'gnb2',
                           'sample_age_s':round((now - parse_dt(r['timestamp_utc'])).total_seconds(), 3)})
        for r in cpu_rows:
            emit('cpu', {**r, 'cycle_id':cycle_id})

    def decision_row(cycle_id, stamp, **values):
        row = dict.fromkeys(logschema.FIELDS['decision'])
        del row['schema_version'], row['run_id']
        row.update(cycle_id=cycle_id, timestamp_utc=stamp, profile=args.profile, policy_sha256=wsm.POLICY_SHA256,
                   latency_definition=latency_definition(TARGET),
                   current_destination=current, intended_destination=current, effective_destination=applied_of(current),
                   pending_candidate=stabilize_state['pending_candidate'], pending_count=stabilize_state['pending_count'],
                   dwell_elapsed_s=round(time.time() - stabilize_state['last_switch'], 3),
                   mode=f'SHADOW_ISOLATED_DNS_{args.method}', action='BLOCKED')
        row.update(values)
        return row

    successes = 0
    schedule_done = False
    traffic = traffic_thread = None
    phase_now = lambda: phase_at(schedule, time.time() - run_start)
    route_lock, route_state = threading.Lock(), {}

    def send(i, offset, phase, stream):
        """One arrival: load.jsonl always; measured streams also request.jsonl (request_id = load_id)."""
        load = {'load_id':f'{stream.name}-{i}', 'timestamp_utc':iso(), 't_sched_offset_s':round(offset, 4), 'target':None,
                'http_status':None, 'outcome':'ERROR', 'time_total_ms':None, 'error':None, 'stream':stream.name,
                'phase':phase, 'destination':stream.target, 'backend_id':None}
        follows_dns = stream.target == FOLLOW_DNS
        addr, active, dns_error = None if follows_dns else EXPECTED_IPS[stream.target], None, None
        if follows_dns:
            with route_lock:  # route and cycle_id come from the same decision
                active = dict(route_state)
                try:
                    addr = bridge.dns_query(domain)
                except Exception as exc:
                    addr, dns_error = None, f'{type(exc).__name__}: {exc}'
            if addr and addr != EXPECTED_IPS[active['applied']]:
                dns_error = f"DNS answer {addr} != {EXPECTED_IPS[active['applied']]}"
            load['destination'] = active['applied']
        connect = starttransfer = backend = None
        if dns_error:
            load.update(outcome='DNS_FAIL', error=dns_error)
        else:
            load['target'] = f'{addr}:{SERVICE_PORT}'
            try:
                connect, starttransfer, total, code, backend = post_task(
                    stream.body, addr, domain, args.fg_source_ip if stream.measured else None)
                load.update(http_status=code, time_total_ms=total, backend_id=backend, outcome='OK' if code == 200 else 'HTTP_ERROR',
                            error=None if code == 200 else f'HTTP {code}')
            except TimeoutError as exc:
                load.update(outcome='TIMEOUT', error=str(exc) or 'timeout')
            except Exception as exc:
                load['error'] = f'{type(exc).__name__}: {exc}'
        emit('load', load)
        if stream.measured:
            emit('request', {'request_id':load['load_id'], 'cycle_id':active['cycle_id'], 'phase':phase, 'profile':args.profile,
                             'timestamp_utc':load['timestamp_utc'], 'dns_qname':domain, 'dns_answer':addr,
                             'dns_rcode':'VERIFY_FAILED' if dns_error else 'NOERROR',
                             'intended_destination':active['intended'], 'backend_id':backend, 'target':load['target'],
                             'time_connect_ms':connect, 'time_starttransfer_ms':starttransfer,
                             'time_total_ms':load['time_total_ms'], 'http_status':load['http_status'],
                             'outcome':load['outcome'], 'error':load['error'], 'slo_ms':workload['slo_ms']})
        return load['outcome']

    try:
        threading.Thread(target=udp_server.serve_forever, daemon=True).start()
        threading.Thread(target=tcp_server.serve_forever, daemon=True).start()
        time.sleep(.1)
        verify_dns('LOCAL', domain)
        for attempt in range(1, args.max_attempts + 1):
            cycle_t0 = time.monotonic()
            if successes >= args.cycles: break
            if traffic and phase_now() == 'AFTER_SCHEDULE':
                schedule_done = True
                print(f'SCHEDULE DONE after {successes} cycles', flush=True)
                break
            if traffic and traffic.aborted:
                invalid_events.append({'timestamp_utc':iso(), 'event':traffic.aborted, 'successful_cycles':successes})
                print(f'STOP: {traffic.aborted}', flush=True)
                break
            if datetime.now(timezone.utc) >= deadline:
                invalid_events.append({'timestamp_utc':iso(), 'event':'deadline_utc reached',
                                       'successful_cycles':successes})
                print(f'STOP: deadline_utc {args.deadline_utc} reached after {successes} cycles', flush=True)
                break
            cycle_id = f'{run_id}:{attempt:04d}'
            probe_rows, cpu_rows = [], []
            try:
                metrics = collect_inputs(args.gateway_url, args.health_samples, 45.0, domain, probe_rows, cpu_rows,
                                         app_body, TARGET['probe_spread_s'])
            except Exception as exc:
                emit_inputs(cycle_id, probe_rows, cpu_rows)
                emit('decision', decision_row(cycle_id, iso(), reason=f'input_blocked: {exc}'))
                print(f'BLOCKED INPUT attempt {attempt}: {exc}', flush=True)
                put_csv(out / 'blocked_inputs.csv', ['timestamp_utc','attempt','reason'],
                        {'timestamp_utc':iso(),'attempt':attempt,'reason':str(exc)})
                append_event('ED_INPUT_BLOCKED', attempt=attempt, profile=args.profile,
                             source_site='gnb2', reason=str(exc))
                time.sleep(5)
                continue
            emit_inputs(cycle_id, probe_rows, cpu_rows)
            cpu_input = {r:metrics[r]['cpu_ratio_debug'] for r in DESTS}
            health_input = {r:metrics[r]['http_health_median_ms'] for r in DESTS}
            max_age = max((r['sample_age_s'] for r in cpu_rows), default=None)
            try:
                graph = {}
                raw_winner, raw_selected_cost, raw_costs = wsm.calculate(None, cpu_input, health_input, graph_out=graph)
                if set(raw_costs) != set(DESTS) or not all(math.isfinite(x) and x >= 0 for x in raw_costs.values()):
                    raise ValueError('invalid WSM weighted costs')
                smooth = wsm.update_ewma(previous, raw_costs)
                if (current not in DESTS or set(smooth) != set(DESTS)
                        or not all(math.isfinite(x) and x >= 0 for x in smooth.values())
                        or smooth[current] == 0):
                    raise ValueError('invalid route or undefined zero current cost')
                selected, tie_applied = wsm.apply_tie_rule(smooth, min(smooth.values()))
                pending = dict(stabilize_state)
                dwell_elapsed = round(time.time() - stabilize_state['last_switch'], 3)
                action, reason, improvement = wsm.stabilize(
                    current, selected, smooth[selected], smooth, pending, time.time(), raw_costs)
                if action not in ('HOLD','WOULD_SWITCH'):
                    raise ValueError('unknown original stabilization action')
            except Exception as exc:
                emit('decision', decision_row(cycle_id, iso(), latency_ms=health_input, cpu_ratio=cpu_input,
                                              max_input_age_s=max_age, reason=f'decision_blocked: {exc}'))
                print(f'BLOCKED DECISION attempt {attempt}: {exc}', flush=True)
                put_csv(out / 'blocked_inputs.csv', ['timestamp_utc','attempt','reason'],
                        {'timestamp_utc':iso(),'attempt':attempt,'reason':str(exc)})
                append_event('ED_DECISION_BLOCKED', attempt=attempt, profile=args.profile,
                             source_site='gnb2', reason=str(exc))
                continue
            route = selected if action == 'WOULD_SWITCH' else current
            decision_stamp = iso()
            decision = {'cycle_id':cycle_id,'timestamp_utc':decision_stamp, 'profile':args.profile,
                        'raw_ed_winner':raw_winner,'raw_costs':raw_costs,
                        'ewma_winner':selected,'ewma_costs':smooth,'alpha':args.alpha,
                        'decision_action':action,'reason':reason,'improvement':improvement,
                        'reference_route':current,'intended_route':route,
                        'applied_route':applied_of(route),'method':args.method,
                        'pending_count':pending['pending_count'],
                        'cpu_and_http_inputs':metrics,'graph':graph,'scientific_valid':False,
                        'capacity_policy':CPU_POLICY}
            decision_path = out / f'decision-{successes+1:03d}.json'
            atomic_json(decision_path, decision)
            v1_decision = decision_row(
                cycle_id, decision_stamp, latency_ms=health_input, cpu_ratio=cpu_input, max_input_age_s=max_age,
                latency_norm={s: health_input[s] / wsm.LAT_REF for s in DESTS}, cpu_norm=dict(cpu_input),
                latency_cost={s: weights['latency'] * health_input[s] / wsm.LAT_REF for s in DESTS},
                cpu_cost={s: weights['cpu'] * cpu_input[s] for s in DESTS},
                raw_cost=raw_costs, ewma_cost=smooth, raw_winner=raw_winner, candidate=selected,
                candidate_cost=smooth[selected], tie_applied=tie_applied, action=action, reason=reason,
                improvement=improvement, pending_candidate=pending['pending_candidate'],
                pending_count=pending['pending_count'], dwell_elapsed_s=dwell_elapsed,
                intended_destination=route, effective_destination=None)
            # User-local test DNS routing only; verification occurs before committing active route.
            applied = applied_of(route)
            try:
                with route_lock:  # traffic sees the new route only together with this cycle_id
                    bridge.save_routing(routing, EXPECTED_IPS[applied])
                    try:
                        verify_dns(applied, domain)
                        v1_decision['effective_destination'] = applied
                    finally:
                        emit('decision', v1_decision)  # effective_destination stays null when DNS verify failed
                    route_state.update(cycle_id=cycle_id, intended=route, applied=applied)
                # Commit stabilization state after verified DNS (route switch only).
                if action == 'WOULD_SWITCH':
                    pending['pending_candidate'] = None
                    pending['pending_count'] = 0
                    pending['last_switch'] = time.time()
                stabilize_state = pending
                current = route
                previous = smooth
                put_csv(out/'ed_cycle_decisions.csv',
                        ['cycle_id','timestamp_utc','run_id','method','raw_ed_winner','ewma_winner','action','reason',
                         'reference_route','intended_route','applied_destination','capacity_policy','scientific_valid'],
                        {'cycle_id':cycle_id,'timestamp_utc':decision_stamp,'run_id':run_id,'method':args.method,
                         'raw_ed_winner':raw_winner,'ewma_winner':selected,'action':action,
                         'reason':reason,'reference_route':decision['reference_route'],
                         'intended_route':route,'applied_destination':applied,
                         'capacity_policy':CPU_POLICY,'scientific_valid':False})
                successes += 1
                append_event('ED_CYCLE_VERIFIED', cycle_id=cycle_id, profile=args.profile,
                             source_site='gnb2', action=action, destination=current, scientific_valid=False)
                print(f'CYCLE {successes}/{args.cycles}: WSM={raw_winner} EWMA={selected} '
                      f'{action} {reason} -> {applied}', flush=True)
                if traffic is None:  # the first arrival needs a decided route; the phase clock starts here
                    run_start = time.time()
                    traffic = Traffic(merged_trace(streams, schedule), send, args.abort_error_rate, schedule)
                    traffic_thread = threading.Thread(target=traffic.run, args=(time.perf_counter(),), daemon=True)
                    traffic_thread.start()
            except Exception as exc:
                bridge.save_routing(routing, EXPECTED_IPS[applied_of(current)])
                append_event('ED_CYCLE_ABORTED', cycle_id=cycle_id, profile=args.profile,
                             source_site='gnb2', reason=str(exc))
                print(f'STOP: request/DNS failure after decision {cycle_id}: {exc}', flush=True)
                raise
            if successes < args.cycles: time.sleep(max(0.0, wsm.INTERVAL - (time.monotonic() - cycle_t0)))
    finally:
        if traffic:
            traffic.stop.set()
            traffic_thread.join(timeout=30)  # in-flight requests have a 15 s timeout
        bridge.save_routing(routing, EXPECTED_IPS['LOCAL'])
        udp_server.shutdown(); tcp_server.shutdown()
        udp_server.server_close(); tcp_server.server_close()
        for f in v1.values():
            f.close()
        config = {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()
                  if not (k == 'fg_source_ip' and v is None)}  # default run keeps the earlier config keys
        if ue_gate:
            config['fg_route_gate'] = ue_gate
        config['guard_file'] = [str(g) for g in args.guard_file]
        config['target_config'] = str(args.target_config)
        config.update(uniform_weights=weights, weights=weights, domain=domain, expected_ips=EXPECTED_IPS,
                      latency_signal=latency_signal, probe_spread_s=TARGET['probe_spread_s'], workload=workload,
                      measurements=measurement_definitions(TARGET),
                      target_config_sha256=file_sha256(args.target_config),
                      phase_origin_utc=datetime.fromtimestamp(run_start, timezone.utc).isoformat(),
                      hotspot_first_request_utc=traffic.first_hotspot_utc if traffic else None,
                      arrivals_sent=traffic.n if traffic else 0, arrivals_failed=traffic.err if traffic else 0,
                      traffic_seed=traffic_seed, pre_run_gate=gate,
                      stream_rates=stream_rates(streams, schedule, traffic.sent if traffic else Counter()))
        manifest = {
            'schema_version': logschema.SCHEMA_V2, 'run_id': run_id,
            'dataset_label': 'PROFILE_SVC_PILOT_NOT_MAIN_STUDY', 'started_utc': started_utc, 'ended_utc': iso(),
            'deadline_utc': args.deadline_utc, 'git_commit': git_value('rev-parse', 'HEAD'),
            'git_dirty': None if git_value('rev-parse', 'HEAD') is None else bool(git_value('status', '--porcelain')),
            'script_sha256': file_sha256(__file__), 'config': config,
            'config_sha256': hashlib.sha256(json.dumps(config, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
            'policy_sha256': wsm.POLICY_SHA256, 'controller_sha256': file_sha256(PROJECT_ROOT / 'controller' / 'controller.py'),
            'node_conditions': {'origin': 'CORE_GATEWAY_PING', **{k: v for k, v in ping.items() if k != 'candidates'}},
            'guard': {'files': guard_files} if guard_files else {'files': [], 'note': 'NOT_PROVIDED'},
            'invalid_run_criteria': logschema.INVALID_RUN_CRITERIA, 'invalid_run_events': invalid_events,
            'files': {k: {'path': f'{k}.jsonl', 'rows': v1_rows[k],
                          'sha256': hashlib.sha256((out / f'{k}.jsonl').read_bytes()).hexdigest()} for k in v1}}
        atomic_json(out / 'manifest.json', logschema.check('manifest', manifest))
    if successes != args.cycles and not schedule_done:
        raise SystemExit(f'STOP: only {successes}/{args.cycles} successful WSM cycles; see {out}')
    print('SUCCESS DECISIONS:', successes)
    print('OUTPUT:', out)

if __name__ == '__main__':
    main()
