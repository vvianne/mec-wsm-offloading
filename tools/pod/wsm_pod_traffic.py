#!/usr/bin/env python3
"""Traffic generator on the gnb-2 host for the WSM controller in Pod form.

The runner's traffic half without its controller half: the same seeded Poisson streams (build_streams,
merged_trace, Traffic), the same /task requests (post_task; with --fg-source-ip the measured foreground leaves
through the UE tunnel uesimtun0) and the same request/load rows. The foreground route comes from the isolated DNS
Pod. Each foreground request reads /state before and after its DNS query, so a row never mixes two decisions.
Runs on the host, not in a Pod: the UE tunnel exists only in the gnb-2 host network.
Writes request.jsonl, load.jsonl and traffic-manifest.json under OUTPUT_BASE/<run_id>/. Sends no Kubernetes call.
"""
from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import re
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen

APP = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(APP / 'tools' / 'shadow'))
import wsm_prelim_gnb2_runner as runner  # noqa: E402
sys.path.insert(0, str(APP / 'tools' / 'pod'))
from wsm_pod_dns import MIXED, routes_of  # noqa: E402  state.json format shared with the DNS Pod

logschema = runner.logschema
STATE_URL = 'http://127.0.0.1:18766/state'
TARGET_PATH = APP / 'controller' / 'service-target.json'
LOOKUP_TRIES = 3


def get_state():
    with urlopen(STATE_URL, timeout=2) as reply:
        return json.load(reply)


def lookup(domain, run_id, profile, run_profile=None):
    """-> (route of profile, DNS answer) of one decision. Retries when /state changed during the DNS query.
    run_profile is the run's profile ('mixed' for a mixed run); default: profile itself."""
    for _ in range(LOOKUP_TRIES):
        before = get_state()
        addr = runner.bridge.dns_query(domain)
        after = get_state()
        if before and after and before.get('cycle_id') == after.get('cycle_id'):
            break
    else:
        raise RuntimeError(f'route changed during {LOOKUP_TRIES} DNS lookups')
    if after.get('run_id') != run_id or after.get('profile') != (run_profile or profile):
        raise RuntimeError(f"DNS state belongs to run {after.get('run_id')} profile {after.get('profile')}")
    if after['cycle_id'].endswith((':0000', ':end')):
        raise RuntimeError(f"no live decision: controller state {after['cycle_id']}")
    route = routes_of(after).get(profile)
    if route is None:
        raise RuntimeError(f"no route for {profile} in {after['cycle_id']}")
    if addr != runner.EXPECTED_IPS[route['applied']]:
        raise RuntimeError(f"DNS answer {addr} != {runner.EXPECTED_IPS[route['applied']]} of {after['cycle_id']}")
    return route, addr


def wait_first_decision(run_id, wait_s):
    """The phase clock starts at the first verified decision, as in the runner."""
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        try:
            state = get_state()
        except (OSError, ValueError):
            state = None
        if state and state.get('run_id') == run_id and not state['cycle_id'].endswith((':0000', ':end')):
            return state
        time.sleep(0.2)
    raise SystemExit(f'STOP: no controller decision for run {run_id} within {wait_s} s')


def parse_args(argv):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--run-id', required=True, help='run_id of run.json in ConfigMap mec-wsm-run')
    p.add_argument('--profile', choices=runner.wsm.PROFILES + (MIXED,), required=True,
                   help=f"{MIXED}: every profile at once, rates from --mix")
    p.add_argument('--method', choices=('ED_DIAGNOSTIC', 'STATIC_LOCAL'), required=True,
                   help='recorded only; must equal run.json method (checked when the logs are merged)')
    p.add_argument('--phase-schedule', required=True, help='e.g. WARMUP:180,NORMAL:540,HOTSPOT:540,RECOVERY:540')
    p.add_argument('--hot-share', required=True, help='e.g. WARMUP:22,NORMAL:22,HOTSPOT:65,RECOVERY:22')
    p.add_argument('--fg-rps', type=float, default=None, help='single profile only')
    p.add_argument('--mix', default=None, help=f"--profile {MIXED} only: foreground rps per profile, "
                   "e.g. urllc:5.67,embb:0.67,mmtc:9")
    p.add_argument('--bg-total-rps', type=float, required=True)
    p.add_argument('--replication', type=int, required=True)
    p.add_argument('--deadline-utc', required=True)
    p.add_argument('--abort-error-rate', type=float, default=0.05)
    p.add_argument('--fg-source-ip', type=lambda v: str(ipaddress.IPv4Address(v)), default=None)
    p.add_argument('--target-config', type=Path, default=TARGET_PATH)
    p.add_argument('--guard-file', type=Path, action='append', default=[])
    p.add_argument('--wait-s', type=float, default=300.0, help='how long to wait for the first decision')
    p.add_argument('--allow-dirty', action='store_true', help='pilot only; recorded in the manifest')
    p.add_argument('--output-base', type=Path, default=Path.home() / 'mec-wsm' / 'traffic')
    args = p.parse_args(argv)
    schedule, hot_share = runner.parse_schedule(args.phase_schedule), dict(runner.parse_schedule(args.hot_share))
    deadline = runner.parse_dt(args.deadline_utc)
    if not re.fullmatch(r'[0-9]{8}T[0-9]{6}Z', args.run_id):
        p.error('--run-id must look like 20261116T080000Z')
    if args.profile == MIXED:
        try:
            args.mix = {name: float(rps) for name, rps in (item.split(':') for item in args.mix.split(','))}
        except (AttributeError, ValueError):
            p.error(f'--profile {MIXED} needs --mix PROFILE:RPS,... for every profile')
        if (args.fg_rps is not None or set(args.mix) != set(runner.wsm.PROFILES)
                or not all(0 < v <= 100 for v in args.mix.values()) or sum(args.mix.values()) > 100):
            p.error(f'--mix needs a 0..100 rps for each of {list(runner.wsm.PROFILES)} (sum <= 100), no --fg-rps')
    elif args.mix is not None or args.fg_rps is None:
        p.error('a single-profile run needs --fg-rps and no --mix')
    if not ((args.profile == MIXED or 0 < args.fg_rps <= 100) and 0 <= args.bg_total_rps <= 100
            and args.replication >= 1
            and 0 < args.abort_error_rate < 1 and args.wait_s > 0):
        p.error('invalid bounds / rate limits')
    if not schedule or any(not 0 <= hot_share.get(name, -1) <= 100 for name, _ in schedule):
        p.error('--hot-share needs a 0..100 value for every phase of --phase-schedule')
    if deadline.tzinfo is None or datetime.now(timezone.utc) >= deadline:
        p.error('--deadline-utc needs a timezone and must be in the future')
    return args, schedule, hot_share, deadline


def main(argv=None):
    args, schedule, hot_share, deadline = parse_args(argv)
    runner.apply_target(runner.load_target(args.target_config))
    gate = runner.pre_run_gate(args.allow_dirty, args.target_config)
    own = 'tools/pod/wsm_pod_traffic.py'
    if runner.head_sha256(own) != runner.file_sha256(__file__):
        if not args.allow_dirty:
            raise SystemExit(f'STOP: {own} differs from HEAD')
        gate['sha256_mismatch_with_head'].append(own)
    ue_gate = runner.ue_route_gate(args.fg_source_ip) if args.fg_source_ip else None
    target, mixed = runner.TARGET, args.profile == MIXED
    profiles = runner.wsm.PROFILES if mixed else (args.profile,)
    domains = {p: f'{p}.face.mec.local.' for p in profiles}
    workloads = {p: target['workloads'][p] for p in profiles}
    bodies = {p: runner.workload_body(workloads[p]) for p in profiles}
    domain, workload, body = domains[profiles[0]], workloads[profiles[0]], bodies[profiles[0]]
    background = target['background']
    traffic_seed = target['base_seed'] + args.replication  # never the method: WSM and Static Local get the same trace
    streams = runner.build_streams(0 if mixed else args.fg_rps, args.bg_total_rps, hot_share, schedule, body,
                                   runner.workload_body(background), traffic_seed, background['hot_site'],
                                   background['other_sites'])
    fg_profile = {'foreground': args.profile}
    if mixed:  # background streams keep their names, so their arrivals equal a single-profile run of this seed
        names = [name for name, _ in schedule]
        streams = [s for s in streams if s.name != 'foreground'] + [
            runner.HotspotLoad(f'fg_{p}', {n: args.mix[p] for n in names}, runner.FOLLOW_DNS, bodies[p],
                               traffic_seed, measured=True) for p in profiles]
        fg_profile = {f'fg_{p}': p for p in profiles}
    guard_files = [{'path': str(g), 'sha256': runner.file_sha256(g)} for g in args.guard_file]
    out = args.output_base / args.run_id
    out.mkdir(parents=True, exist_ok=False)
    files = {k: (out / f'{k}.jsonl').open('x', encoding='utf-8') for k in ('request', 'load')}
    rows, events, lock = dict.fromkeys(files, 0), [], threading.Lock()
    started = runner.iso()

    def emit(kind, row):
        row = logschema.check(kind, {'schema_version': logschema.SCHEMA_V2, 'run_id': args.run_id, **row})
        with lock:
            files[kind].write(json.dumps(row, allow_nan=False) + '\n')
            files[kind].flush()
            rows[kind] += 1

    def send(i, offset, phase, stream):
        """One arrival, as the runner's send: load.jsonl always; the measured foreground also request.jsonl."""
        load = {'load_id': f'{stream.name}-{i}', 'timestamp_utc': runner.iso(), 't_sched_offset_s': round(offset, 4),
                'target': None, 'http_status': None, 'outcome': 'ERROR', 'time_total_ms': None, 'error': None,
                'stream': stream.name, 'phase': phase, 'destination': stream.target, 'backend_id': None}
        follows_dns = stream.target == runner.FOLLOW_DNS
        profile = fg_profile.get(stream.name, profiles[0])
        name = domains[profile]
        addr, active, dns_error = None if follows_dns else runner.EXPECTED_IPS[stream.target], None, None
        if follows_dns:
            try:
                active, addr = lookup(name, args.run_id, profile, args.profile)
            except Exception as exc:
                dns_error = f'{type(exc).__name__}: {exc}'
            load['destination'] = active['applied'] if active else None
        connect = starttransfer = backend = None
        if dns_error:
            load.update(outcome='DNS_FAIL', error=dns_error)
        else:
            load['target'] = f'{addr}:{runner.SERVICE_PORT}'
            try:
                connect, starttransfer, total, code, backend = runner.post_task(
                    stream.body, addr, name, args.fg_source_ip if stream.measured else None)
                load.update(http_status=code, time_total_ms=total, backend_id=backend,
                            outcome='OK' if code == 200 else 'HTTP_ERROR', error=None if code == 200 else f'HTTP {code}')
            except TimeoutError as exc:
                load.update(outcome='TIMEOUT', error=str(exc) or 'timeout')
            except Exception as exc:
                load['error'] = f'{type(exc).__name__}: {exc}'
        emit('load', load)
        if stream.measured:
            emit('request', {'request_id': load['load_id'], 'cycle_id': active['cycle_id'] if active else None,
                             'phase': phase, 'profile': profile, 'timestamp_utc': load['timestamp_utc'],
                             'dns_qname': name, 'dns_answer': addr,
                             'dns_rcode': 'VERIFY_FAILED' if dns_error else 'NOERROR',
                             'intended_destination': active['intended'] if active else None, 'backend_id': backend,
                             'target': load['target'], 'time_connect_ms': connect,
                             'time_starttransfer_ms': starttransfer, 'time_total_ms': load['time_total_ms'],
                             'http_status': load['http_status'], 'outcome': load['outcome'], 'error': load['error'],
                             'slo_ms': workloads[profile]['slo_ms']})
        return load['outcome']

    traffic, first, run_start = None, None, None
    try:
        print(f'WAITING for the first decision of run {args.run_id}', flush=True)
        first = wait_first_decision(args.run_id, args.wait_s)
        run_start = time.time()
        traffic = runner.Traffic(runner.merged_trace(streams, schedule), send, args.abort_error_rate, schedule)
        thread = threading.Thread(target=traffic.run, args=(time.perf_counter(),), daemon=True)
        thread.start()
        routes = ', '.join(f"{p}={r['applied']}" for p, r in routes_of(first).items())
        print(f"TRAFFIC started at {first['cycle_id']} ({routes})", flush=True)
        while thread.is_alive():
            thread.join(1.0)
            if traffic.aborted:
                events.append({'timestamp_utc': runner.iso(), 'event': traffic.aborted})
                break
            if datetime.now(timezone.utc) >= deadline:
                events.append({'timestamp_utc': runner.iso(), 'event': 'deadline_utc reached'})
                break
        traffic.stop.set()
        thread.join(timeout=30)  # in-flight requests have a 15 s timeout
    finally:
        for f in files.values():
            f.close()
        config = {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()}
        config['guard_file'] = [str(g) for g in args.guard_file]
        if not mixed:
            config.pop('mix')  # single-profile manifests keep their earlier keys
        config.update(domain=domains if mixed else domain, expected_ips=runner.EXPECTED_IPS,
                      workload=workloads if mixed else workload,
                      latency_signal=target['latency_signal'], target_config_sha256=runner.file_sha256(args.target_config),
                      traffic_seed=traffic_seed, pre_run_gate=gate, fg_route_gate=ue_gate,
                      real_hotspot_controlled=runner.hotspot_controlled(hot_share, args.bg_total_rps),
                      body_sha256=({p: hashlib.sha256(b).hexdigest() for p, b in bodies.items()} if mixed
                                   else hashlib.sha256(body).hexdigest()), first_decision_state=first,
                      phase_origin_utc=datetime.fromtimestamp(run_start, timezone.utc).isoformat() if run_start else None,
                      hotspot_first_request_utc=traffic.first_hotspot_utc if traffic else None,
                      arrivals_sent=traffic.n if traffic else 0, arrivals_failed=traffic.err if traffic else 0,
                      stream_rates=runner.stream_rates(streams, schedule, traffic.sent if traffic else runner.Counter()))
        runner.atomic_json(out / 'traffic-manifest.json', {
            'run_id': args.run_id, 'role': 'TRAFFIC_GNB2_HOST', 'started_utc': started, 'ended_utc': runner.iso(),
            'deadline_utc': args.deadline_utc, 'git_commit': runner.git_value('rev-parse', 'HEAD'),
            'script_sha256': runner.file_sha256(__file__), 'runner_sha256': runner.file_sha256(runner.__file__),
            'config': config, 'invalid_run_events': events,
            'guard': {'files': guard_files} if guard_files else {'files': [], 'note': 'NOT_PROVIDED'},
            'files': {k: {'path': f'{k}.jsonl', 'rows': rows[k], 'sha256': runner.file_sha256(out / f'{k}.jsonl')}
                      for k in files}})
    print(f'ARRIVALS {traffic.n} sent, {traffic.err} failed; OUTPUT {out}', flush=True)
    if events:
        raise SystemExit(f"STOP: {events[0]['event']}")


if __name__ == '__main__':
    main()
