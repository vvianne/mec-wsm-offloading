#!/usr/bin/env python3
"""WSM controller in Pod form on core-5g.

Decision code is the gnb-2 runner's: controller.calculate, update_ewma, apply_tie_rule and stabilize with the current policy.
Inputs: RTT rows from the probe Pod on gnb-2 (runner.collect_rtt runs there) and CPU from the Metrics API, read in
this Pod with the CPU gateway's own checks (gateway.collect). Output: a PATCH of ConfigMap mec-wsm-routing only;
the isolated DNS Pod on gnb-2 serves it. Never touches the original controller, mec-dns-v2 or their ConfigMaps.
Writes probe/cpu/decision JSONL (schema v2) and controller-manifest.json under OUT_BASE/<run_id>/.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import urlopen

APP = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(APP / 'tools' / 'shadow'))
import wsm_prelim_gnb2_runner as runner  # noqa: E402  also imports controller.controller (current policy) and logschema
import wsm_prelim_core_gateway as gateway  # noqa: E402
sys.path.insert(0, str(APP / 'tools' / 'pod'))
from wsm_pod_dns import MIXED  # noqa: E402  state.json format shared with the DNS Pod

wsm, logschema, DESTS = runner.wsm, runner.logschema, runner.DESTS
NAMESPACE = 'mec-task-offloading'
ROUTING_CM = 'mec-wsm-routing'
PROBE_SELECTOR = 'app=mec-wsm-probe'
TARGET_PATH = APP / 'controller' / 'service-target.json'
RUN_CM = 'mec-wsm-run'  # read through the API at start: a mounted ConfigMap can lag a fresh patch by ~1 min
OUT_BASE = Path(os.environ.get('OUT_BASE', '/var/lib/mec-wsm/runs'))
PROBE_PORT = int(os.environ.get('PROBE_PORT', '18082'))
CPU_ORIGIN = 'METRICS_API_IN_CORE_POD'
MAX_AGE_S = 45.0  # same bound as the runner and tools/tahap_c/evaluate.py METRICS_LAG_MAX_S
DNS_VERIFY_S = 5.0  # DNS Pod polls the ConfigMap every 0.5 s
RUN_KEYS = {'armed', 'run_id', 'profile', 'method', 'cycles', 'max_attempts', 'health_samples', 'deadline_utc'}
PROBE_BASE = None


def api_kubectl(*args):
    """gateway.collect() runs two read-only kubectl commands; answer them from the in-cluster API with this Pod's
    ServiceAccount, so the gateway's pod, limit and metric-age checks stay one implementation."""
    if args == ('-n', gateway.NAMESPACE, 'get', 'pods', '-o', 'json'):
        return wsm.kube('GET', f'/api/v1/namespaces/{gateway.NAMESPACE}/pods')
    if (len(args) == 3 and args[:2] == ('get', '--raw')
            and args[2] == f'/apis/metrics.k8s.io/v1beta1/namespaces/{gateway.NAMESPACE}/pods'):
        return wsm.kube('GET', args[2])
    raise ValueError(f'unexpected kubectl call {args}')


def get_json(url, timeout):
    """GET -> parsed body; an HTTP error body is returned with an 'error' key, never raised."""
    try:
        with urlopen(url, timeout=timeout) as reply:
            return json.load(reply)
    except HTTPError as exc:
        try:
            body = json.load(exc)
        except ValueError:
            body = {}
        body.setdefault('error', f'HTTP {exc.code}')
        return body


def probe_base():
    """http://<node IP>:PROBE_PORT of the one Ready probe Pod; hostNetwork, so its podIP is the gnb-2 node IP."""
    pods = wsm.kube('GET', f'/api/v1/namespaces/{NAMESPACE}/pods?labelSelector={quote(PROBE_SELECTOR)}')['items']
    ready = [p for p in pods if p['status'].get('phase') == 'Running' and not p['metadata'].get('deletionTimestamp')
             and any(c.get('type') == 'Ready' and c.get('status') == 'True' for c in p['status'].get('conditions', []))]
    if len(ready) != 1:
        raise ValueError(f'expected one Ready probe Pod ({PROBE_SELECTOR}), found {len(ready)}')
    if ready[0]['spec'].get('nodeName') != runner.EXPECTED_WORKLOADS['LOCAL'][1]:
        raise ValueError('probe Pod is not on the LOCAL node; RTT must be measured from the UE side')
    return f"http://{ready[0]['status']['podIP']}:{PROBE_PORT}"


def remote_rtt(health_samples, domain, probe_rows, app_body=None, spread_s=0):
    """Stands in for runner.collect_rtt inside runner.collect_inputs; the real one runs in the probe Pod on gnb-2."""
    if app_body is not None:
        raise ValueError('Pod form supports latency_signal tcp_connect_min only')
    reply = get_json(f"{PROBE_BASE}/rtt?{urlencode({'samples': health_samples, 'domain': domain})}",
                     timeout=spread_s + 20)
    probe_rows.extend(reply.get('rows', []))
    if 'error' in reply:
        raise ValueError(f"probe Pod: {reply['error']}")
    if reply.get('probe_spread_s') != spread_s or reply.get('latency_signal') != runner.TARGET['latency_signal']:
        raise ValueError('probe Pod runs a different target config')
    probes = {role: [r for r in reply['rows'] if r['destination'] == role] for role in DESTS}
    return probes, {role: float(reply['latency'][role]) for role in DESTS}


def profiles_of(profile):
    return wsm.PROFILES if profile == MIXED else (profile,)


def publish(run_id, profile, cycle_id, intended, applied):
    """The only cluster write: state.json of this controller's own ConfigMap."""
    route = {'intended': intended, 'applied': applied, 'ip': runner.EXPECTED_IPS[applied]}
    if profile == MIXED:
        # scenario S2: one route for every profile, from one uniform WSM decision
        state = {'run_id': run_id, 'profile': profile, 'cycle_id': cycle_id,
                 'routes': {p: dict(route) for p in wsm.PROFILES}, 'written_utc': runner.iso()}
    else:
        state = {'run_id': run_id, 'profile': profile, 'cycle_id': cycle_id, **route, 'written_utc': runner.iso()}
    wsm.kube('PATCH', f'/api/v1/namespaces/{NAMESPACE}/configmaps/{ROUTING_CM}',
            {'data': {'state.json': json.dumps(state, sort_keys=True)}})


def verify_dns(cycle_id, applied, domain):
    """runner.verify_dns condition (UDP and TCP answer the applied IP) plus the served cycle_id, asked through
    the probe Pod because only a Pod on gnb-2 shares the loopback the isolated DNS listens on."""
    want, deadline, last = runner.EXPECTED_IPS[applied], time.monotonic() + DNS_VERIFY_S, None
    while time.monotonic() < deadline:
        last = get_json(f"{PROBE_BASE}/dns?{urlencode({'domain': domain})}", timeout=5)
        if (last.get('state') or {}).get('cycle_id') == cycle_id and last.get('udp') == want == last.get('tcp'):
            return want
        time.sleep(0.25)
    raise RuntimeError(f'isolated DNS did not serve {applied} for {cycle_id} within {DNS_VERIFY_S} s: {last}')


def decide(current, previous, stab, cpu_input, latency_input, now):
    """One cycle of wsm_prelim_gnb2_runner.main without I/O: WSM cost, EWMA, tie rule, stabilize.
    stab is not changed; the returned pending is committed by the caller after the DNS check, as in the runner."""
    graph = {}
    raw_winner, _, raw = wsm.calculate(None, cpu_input, latency_input, graph_out=graph)
    if set(raw) != set(DESTS) or not all(math.isfinite(x) and x >= 0 for x in raw.values()):
        raise ValueError('invalid WSM weighted costs')
    smooth = wsm.update_ewma(previous, raw)
    if (current not in DESTS or set(smooth) != set(DESTS)
            or not all(math.isfinite(x) and x >= 0 for x in smooth.values()) or smooth[current] == 0):
        raise ValueError('invalid route or undefined zero current cost')
    candidate, tie_applied = wsm.apply_tie_rule(smooth, min(smooth.values()))
    pending = dict(stab)
    action, reason, improvement = wsm.stabilize(current, candidate, smooth[candidate], smooth, pending, now, raw)
    if action not in ('HOLD', 'WOULD_SWITCH'):
        raise ValueError('unknown original stabilization action')
    return {'raw_winner': raw_winner, 'raw': raw, 'smooth': smooth, 'candidate': candidate,
            'tie_applied': tie_applied, 'pending': pending, 'action': action, 'reason': reason,
            'improvement': improvement, 'route': candidate if action == 'WOULD_SWITCH' else current, 'graph': graph}


def load_run(text):
    """run.json of ConfigMap mec-wsm-run -> dict, with the runner's bounds. run_id is also the output directory."""
    run = json.loads(text)
    if set(run) != RUN_KEYS:
        raise ValueError(f'run config keys must be {sorted(RUN_KEYS)}')
    if not re.fullmatch(r'[0-9]{8}T[0-9]{6}Z', str(run['run_id'])):
        raise ValueError('run_id must look like 20261116T080000Z')
    if run['profile'] not in wsm.PROFILES + (MIXED,) or run['method'] not in ('ED_DIAGNOSTIC', 'STATIC_LOCAL'):
        raise ValueError('unknown profile or method')
    if type(run['armed']) is not bool or not all(type(run[k]) is int for k in ('cycles', 'max_attempts', 'health_samples')):
        raise ValueError('armed must be bool; cycles, max_attempts, health_samples must be int')
    if not (1 <= run['cycles'] <= 200 and 1 <= run['health_samples'] <= 5 and run['max_attempts'] >= run['cycles']):
        raise ValueError('invalid bounds')
    if runner.parse_dt(run['deadline_utc']).tzinfo is None:
        raise ValueError('deadline_utc needs a timezone, e.g. Z')
    return run


def file_sha256(path):
    return runner.file_sha256(path)  # LF-normalized, the same hash the traffic side records


def measurements():
    m = runner.measurement_definitions(runner.TARGET)
    m['rtt']['source'] = ('probe Pod mec-wsm-probe on gnb-2 (hostNetwork) runs runner.collect_rtt: same probes '
                          'as the runner, from the gnb-2 host network, never the UE tunnel')
    m['rtt']['sample_age_s'] = 's, row write time on core - timestamp_utc on gnb-2; spans two clocks'
    m['cpu']['source'] = ('metrics.k8s.io PodMetrics read in the controller Pod on core through the in-cluster API '
                          '(ServiceAccount mec-wsm-controller, read-only) with wsm_prelim_core_gateway.collect checks')
    m['cpu']['timestamp_utc'] = 'snapshot checked, wall clock of core-5g'
    return m


def run_cycles(run, out):
    run_id, profile, method = run['run_id'], run['profile'], run['method']
    domains = [f'{p}.face.mec.local.' for p in profiles_of(profile)]
    domain = domains[0]  # RTT probes go to the site IPs; the name only has to be one the probe Pod accepts
    applied_of = (lambda route: 'LOCAL') if method == 'STATIC_LOCAL' else (lambda route: route)
    weights = wsm.weights_for_profile(None)
    deadline = runner.parse_dt(run['deadline_utc'])
    spread = runner.TARGET['probe_spread_s']
    files = {k: (out / f'{k}.jsonl').open('x', encoding='utf-8') for k in ('probe', 'cpu', 'decision')}
    rows, events, started = dict.fromkeys(files, 0), [], runner.iso()
    current, previous = 'LOCAL', None
    stab = {'pending_candidate': None, 'pending_count': 0, 'last_switch': time.time() - wsm.MIN_DWELL}
    successes = 0

    def emit(kind, row):
        row = logschema.check(kind, {'schema_version': logschema.SCHEMA_V2, 'run_id': run_id, **row})
        files[kind].write(json.dumps(row, allow_nan=False) + '\n')
        files[kind].flush()
        rows[kind] += 1

    def emit_inputs(cycle_id, probe_rows, cpu_rows):
        now = datetime.now(timezone.utc)
        for r in probe_rows:
            emit('probe', {**r, 'cycle_id': cycle_id, 'probe_id': uuid.uuid4().hex, 'source_site': 'gnb2',
                           'sample_age_s': round((now - runner.parse_dt(r['timestamp_utc'])).total_seconds(), 3)})
        for r in cpu_rows:
            emit('cpu', {**r, 'cycle_id': cycle_id})

    def decision_row(cycle_id, stamp, **values):
        row = dict.fromkeys(logschema.FIELDS['decision'])
        del row['schema_version'], row['run_id']
        row.update(cycle_id=cycle_id, timestamp_utc=stamp, profile=profile, policy_sha256=wsm.POLICY_SHA256,
                   latency_definition=runner.latency_definition(runner.TARGET),
                   current_destination=current, intended_destination=current, effective_destination=applied_of(current),
                   pending_candidate=stab['pending_candidate'], pending_count=stab['pending_count'],
                   dwell_elapsed_s=round(time.time() - stab['last_switch'], 3),
                   mode=f'POD_ISOLATED_DNS_{method}', action='BLOCKED')
        row.update(values)
        return row

    try:
        publish(run_id, profile, f'{run_id}:0000', 'LOCAL', 'LOCAL')
        for name in domains:
            verify_dns(f'{run_id}:0000', 'LOCAL', name)
        for attempt in range(1, run['max_attempts'] + 1):
            cycle_t0 = time.monotonic()
            if successes >= run['cycles']:
                break
            if not still_armed(run_id):  # normal end: the operator disarms once the traffic schedule is done
                print(f'DISARMED after {successes} cycles', flush=True)
                break
            if datetime.now(timezone.utc) >= deadline:
                events.append({'timestamp_utc': runner.iso(), 'event': 'deadline_utc reached',
                               'successful_cycles': successes})
                break
            cycle_id = f'{run_id}:{attempt:04d}'
            probe_rows, cpu_rows = [], []
            try:
                metrics = runner.collect_inputs(None, run['health_samples'], MAX_AGE_S, domain, probe_rows, cpu_rows,
                                                None, spread)
            except Exception as exc:
                emit_inputs(cycle_id, probe_rows, cpu_rows)
                emit('decision', decision_row(cycle_id, runner.iso(), reason=f'input_blocked: {exc}'))
                print(f'BLOCKED INPUT attempt {attempt}: {exc}', flush=True)
                time.sleep(5)
                continue
            emit_inputs(cycle_id, probe_rows, cpu_rows)
            cpu_input = {r: metrics[r]['cpu_ratio_debug'] for r in DESTS}
            latency_input = {r: metrics[r]['http_health_median_ms'] for r in DESTS}
            max_age = max((r['sample_age_s'] for r in cpu_rows), default=None)
            dwell_elapsed = round(time.time() - stab['last_switch'], 3)
            try:
                d = decide(current, previous, stab, cpu_input, latency_input, time.time())
            except Exception as exc:
                emit('decision', decision_row(cycle_id, runner.iso(), latency_ms=latency_input, cpu_ratio=cpu_input,
                                              max_input_age_s=max_age, reason=f'decision_blocked: {exc}'))
                print(f'BLOCKED DECISION attempt {attempt}: {exc}', flush=True)
                continue
            applied = applied_of(d['route'])
            row = decision_row(
                cycle_id, runner.iso(), latency_ms=latency_input, cpu_ratio=cpu_input, max_input_age_s=max_age,
                latency_norm={s: latency_input[s] / wsm.LAT_REF for s in DESTS}, cpu_norm=dict(cpu_input),
                latency_cost={s: weights['latency'] * latency_input[s] / wsm.LAT_REF for s in DESTS},
                cpu_cost={s: weights['cpu'] * cpu_input[s] for s in DESTS},
                raw_cost=d['raw'], ewma_cost=d['smooth'], raw_winner=d['raw_winner'], candidate=d['candidate'],
                candidate_cost=d['smooth'][d['candidate']], tie_applied=d['tie_applied'], action=d['action'],
                reason=d['reason'], improvement=d['improvement'], pending_candidate=d['pending']['pending_candidate'],
                pending_count=d['pending']['pending_count'], dwell_elapsed_s=dwell_elapsed,
                intended_destination=d['route'], effective_destination=None)
            try:
                publish(run_id, profile, cycle_id, d['route'], applied)
                for name in domains:
                    verify_dns(cycle_id, applied, name)
                row['effective_destination'] = applied
            finally:
                emit('decision', row)  # effective_destination stays null when the DNS check failed
            pending = d['pending']
            if d['action'] == 'WOULD_SWITCH':  # commit after the verified DNS, as the runner does
                pending.update(pending_candidate=None, pending_count=0, last_switch=time.time())
            stab, current, previous = pending, d['route'], d['smooth']
            successes += 1
            print(f"CYCLE {successes}/{run['cycles']}: WSM={d['raw_winner']} EWMA={d['candidate']} "
                  f"{d['action']} {d['reason']} -> {applied}", flush=True)
            if successes < run['cycles']:
                time.sleep(max(0.0, wsm.INTERVAL - (time.monotonic() - cycle_t0)))
    except (Exception, SystemExit) as exc:  # SystemExit: SIGTERM when the operator scales the Pod to 0
        events.append({'timestamp_utc': runner.iso(), 'event': f'stopped: {type(exc).__name__}: {exc}',
                       'successful_cycles': successes})
        raise
    finally:
        try:
            publish(run_id, profile, f'{run_id}:end', 'LOCAL', 'LOCAL')
        except Exception as exc:
            events.append({'timestamp_utc': runner.iso(), 'event': f'route reset failed: {exc}'})
        for f in files.values():
            f.close()
        runner.atomic_json(out / 'controller-manifest.json', {
            'run_id': run_id, 'started_utc': started, 'ended_utc': runner.iso(), 'run_config': run,
            'mode': f'POD_ISOLATED_DNS_{method}', 'successful_cycles': successes, 'invalid_run_events': events,
            'policy_sha256': wsm.POLICY_SHA256, 'controller_sha256': file_sha256(APP / 'controller' / 'controller.py'),
            'script_sha256': file_sha256(__file__), 'target_config_sha256': file_sha256(TARGET_PATH),
            'bundle': json.loads((APP / 'BUNDLE.json').read_text()) if (APP / 'BUNDLE.json').is_file() else None,
            'probe_base': PROBE_BASE, 'weights': weights, 'measurements': measurements(),
            'latency_signal': runner.TARGET['latency_signal'], 'probe_spread_s': spread,
            'files': {k: {'path': f'{k}.jsonl', 'rows': rows[k], 'sha256': file_sha256(out / f'{k}.jsonl')}
                      for k in files}})
    return successes


def current_run():
    return load_run(wsm.kube('GET', f'/api/v1/namespaces/{NAMESPACE}/configmaps/{RUN_CM}')['data']['run.json'])


def still_armed(run_id):
    """Operator ends a run by disarming run.json (or arming another run_id). An API error never ends a run."""
    try:
        run = current_run()
    except Exception:
        return True
    return run['armed'] and run['run_id'] == run_id


def setup():
    """Point runner and gateway at the service target and swap their two I/O functions for Pod-side ones."""
    global PROBE_BASE
    if sys.version_info < (3, 8):
        raise SystemExit('STOP: Python >= 3.8 needed (the runner uses :=)')
    runner.apply_target(runner.load_target(TARGET_PATH))
    (gateway.ROLES, gateway.NAMESPACE, gateway.CONTAINER, gateway.CPU_LIMIT_CORES,
     gateway.CPU_POLICY) = gateway.load_target(TARGET_PATH)
    if runner.TARGET['weights'] != wsm.weights_for_profile(None):
        raise SystemExit('STOP: target weights differ from policy legacy_weights')
    if runner.TARGET['latency_signal'] != wsm.LATENCY_SIGNAL:
        raise SystemExit('STOP: target latency_signal differs from policy')
    gateway.kubectl = api_kubectl
    runner.gateway_snapshot = lambda url: gateway.collect()
    runner.collect_rtt = remote_rtt
    runner.CPU_ORIGIN = CPU_ORIGIN
    PROBE_BASE = probe_base()


def on_sigterm(signum, frame):
    raise SystemExit('SIGTERM')  # runs run_cycles' finally: route back to LOCAL, manifest written


def main():
    """Long-lived like the original controller Deployment: one Pod serves every run, so the cluster guard sees no
    new Pod per run. Waits for an armed run.json with a run_id that has no output directory yet."""
    signal.signal(signal.SIGTERM, on_sigterm)
    setup()
    last = None
    while True:
        try:
            run = current_run()
            out = OUT_BASE / run['run_id']
            if run['armed'] and not out.exists():
                out.mkdir(parents=True)
                print(f'RUN {run["run_id"]} {run["method"]} {run["profile"]} -> {out}', flush=True)
                try:
                    print('SUCCESS DECISIONS:', run_cycles(run, out), flush=True)
                except Exception as exc:
                    print(f'STOP: {type(exc).__name__}: {exc}', flush=True)
            state = f"armed={run['armed']} run_id={run['run_id']} done={out.exists()}"
        except Exception as exc:  # unreadable run.json: report once, keep waiting
            state = f'run config unreadable: {type(exc).__name__}: {exc}'
        if state != last:
            print(f'WAITING: {state}', flush=True)
            last = state
        time.sleep(5)


if __name__ == '__main__':
    main()
