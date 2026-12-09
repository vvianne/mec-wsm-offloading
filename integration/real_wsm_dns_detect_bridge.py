#!/usr/bin/env python3
"""gNB2-side: apply confirmed WSM decisions to USER-LOCAL DNS and send real /detect.

No Kubernetes actions, no shared DNS writes, no 5G UE claims. One decision per invocation.
Only for URLLC from source host gNB2; baseline reference LOCAL.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import http.client
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time

from isolated_wsm_dns_integration_test import (
    DESTINATIONS, DOMAIN, HOST, PORT, import_resolver, dns_query, save_routing
)

FIELDS = [
    'timestamp_utc','ed_timestamp_utc','profile','method','phase','source_site',
    'decision_candidate','decision_action','decision_reason','reference_route',
    'applied_destination','dns_udp','dns_tcp','http_status','face_count',
    'dns_lookup_ms','http_latency_ms','client_e2e_latency_ms',
    'latency_scope','backend_identity_verified','input_merge','raw_ed_candidate',
    'cpu_capacity_policy','scientific_valid','decision_sha256','error',
]


def atomic_json(path: Path, data: dict) -> None:
    tmp = path.with_suffix('.tmp')
    with tmp.open('w', encoding='utf-8') as fh:
        json.dump(data, fh, indent=2, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def append_csv(path: Path, record: dict) -> None:
    is_new = not path.exists()
    with path.open('a', newline='', encoding='utf-8') as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS, extrasaction='ignore')
        if is_new:
            writer.writeheader()
        writer.writerow(record)
        fh.flush()
        os.fsync(fh.fileno())


def check_decision(row: dict, *, initial_route: str, previous_timestamp: str | None):
    if not isinstance(row, dict):
        raise ValueError('decision not an object')
    expect = {
        'mode': 'live', 'profile': 'urllc', 'dns_patch': False,
        'active_steering_verified': False, 'scientific_valid': False,
        'cpu_capacity_policy': 'NOMINAL_ONE_CORE_ENGINEERING_ONLY',
        'ewma_applied_by_this_orchestrator': True,
    }
    for k, v in expect.items():
        if row.get(k) != v:
            raise ValueError(f'{k}: expected {v!r}; got {row.get(k)!r}')
    if row.get('reference_route') != initial_route:
        raise ValueError(f'reference_route mismatch: decision={row.get("reference_route")}, isolated_active={initial_route}')
    candidate = row.get('selected_destination')
    action = row.get('action')
    if candidate not in DESTINATIONS or action not in ('HOLD', 'WOULD_SWITCH'):
        raise ValueError('invalid WSM candidate or action')
    if action == 'WOULD_SWITCH' and candidate == initial_route:
        raise ValueError('WOULD_SWITCH points to current route')
    if action == 'HOLD' and row.get('reason') == 'confirmed_improvement':
        raise ValueError('inconsistent HOLD reason')
    timestamp = row.get('timestamp_utc')
    if not isinstance(timestamp, str):
        raise ValueError('missing WSM timestamp')
    stamp = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('WSM timestamp has no timezone')
    age = (datetime.now(timezone.utc) - stamp).total_seconds()
    if not -10 <= age <= 240:
        raise ValueError(f'WSM decision not recent: age={age:.1f}s')
    if previous_timestamp and timestamp <= previous_timestamp:
        raise ValueError('stale/duplicate decision, refusing to replay')
    return candidate, action


def detect(image: bytes, ip: str, *, domain: str = DOMAIN) -> tuple[int, int | None, float]:
    boundary = 'mec-wsm-integration-' + hashlib.sha256(image).hexdigest()[:20]
    mime = 'image/jpeg' if image.startswith(b'\xff\xd8\xff') else 'application/octet-stream'
    body = (f'--{boundary}\r\n'
            'Content-Disposition: form-data; name="image"; filename="sample.jpg"\r\n'
            f'Content-Type: {mime}\r\n\r\n').encode() + image + f'\r\n--{boundary}--\r\n'.encode()
    headers = {
        'Host': domain.rstrip('.'), 'Content-Type': f'multipart/form-data; boundary={boundary}',
        'Content-Length': str(len(body)), 'Connection': 'close',
    }
    c = http.client.HTTPConnection(ip, 5000, timeout=15)
    start = time.perf_counter()
    try:
        c.request('POST', '/detect', body=body, headers=headers)
        response = c.getresponse()
        raw = response.read(1024 * 1024)
        latency = (time.perf_counter() - start) * 1000
        parsed = json.loads(raw.decode('utf-8'))
        if response.status != 200 or not isinstance(parsed, dict) or not isinstance(parsed.get('face_count'), int) or not isinstance(parsed.get('faces'), list):
            raise RuntimeError(f'invalid /detect response: HTTP={response.status}, payload={str(parsed)[:180]}')
        return response.status, parsed['face_count'], latency
    finally:
        c.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--resolver', type=Path, required=True)
    parser.add_argument('--image', type=Path, default=Path('/tmp/mec-face-benchmark.jpg'))
    parser.add_argument('--workdir', type=Path, default=Path.home() / 'skripsi-offloading-mec/measurements/ed-dns-live-integration')
    args = parser.parse_args()
    if HOST != '127.0.0.1' or PORT != 15353:
        raise RuntimeError('refusing non-loopback DNS binding')
    image = args.image.read_bytes()
    if not image or len(image) > 2_500_000:
        raise ValueError('unexpected face image size')
    decision_bytes = sys.stdin.buffer.read(200_000)
    if not decision_bytes or not decision_bytes.strip():
        raise ValueError('one WSM JSON record expected on stdin')
    row = json.loads(decision_bytes)
    workdir = args.workdir.expanduser().resolve()
    workdir.mkdir(parents=True, exist_ok=True)
    statepath = workdir / 'applied-state.json'
    csvpath = workdir / 'ed-dns-detect.csv'
    routing = workdir / 'urllc-routing.txt'
    state = json.loads(statepath.read_text(encoding='utf-8')) if statepath.exists() else {
        'active': 'LOCAL', 'last_decision_timestamp': None,
        'source': 'ISOLATED_INITIAL_LOCAL_ASSUMPTION',
    }
    current = state['active']
    if current not in DESTINATIONS:
        raise ValueError('corrupt isolated active route state')
    candidate, action = check_decision(row, initial_route=current, previous_timestamp=state['last_decision_timestamp'])
    expected = candidate if action == 'WOULD_SWITCH' else current
    decision_sha = hashlib.sha256(decision_bytes).hexdigest()
    resolver = import_resolver(args.resolver)
    resolver.HOST_ROUTES = {DOMAIN: str(routing)}
    resolver.HOST, resolver.PORT = HOST, PORT
    save_routing(routing, DESTINATIONS[current])
    udp_server = resolver.ThreadingUDPServer((HOST, PORT), resolver.UDPHandler)
    tcp_server = resolver.ThreadingTCPServer((HOST, PORT), resolver.TCPHandler)
    try:
        threading.Thread(target=udp_server.serve_forever, daemon=True).start()
        threading.Thread(target=tcp_server.serve_forever, daemon=True).start()
        time.sleep(.05)
        start = time.perf_counter()
        save_routing(routing, DESTINATIONS[expected])
        resolved = dns_query(DOMAIN)
        resolved_tcp = dns_query(DOMAIN, tcp=True)
        dns_ms = (time.perf_counter() - start) * 1000
        if resolved != DESTINATIONS[expected] or resolved_tcp != resolved:
            raise RuntimeError(f'DNS mismatch: {resolved} / {resolved_tcp} vs {expected}')
        http_status, count, http_ms = detect(image, resolved)
        # Commit applied state only after UDP DNS + TCP DNS + real application success.
        new_state = {
            'active': expected,
            'last_decision_timestamp': row['timestamp_utc'],
            'source': 'APPLIED_LOCAL_ISOLATED_DNS_VERIFIED_HTTP',
        }
        atomic_json(statepath, new_state)
        record = {
            'timestamp_utc': datetime.now(timezone.utc).isoformat(),
            'ed_timestamp_utc': row['timestamp_utc'],
            'profile': 'urllc', 'method': 'ED_DIAGNOSTIC_INTEGRATION',
            'phase': 'UNCONTROLLED', 'source_site': 'GNB2_HOST_NOT_UE',
            'decision_candidate': candidate, 'decision_action': action,
            'decision_reason': row.get('reason'), 'reference_route': current,
            'applied_destination': expected, 'dns_udp': resolved,
            'dns_tcp': resolved_tcp, 'http_status': http_status,
            'face_count': count, 'dns_lookup_ms': round(dns_ms, 3),
            'http_latency_ms': round(http_ms, 3),
            'client_e2e_latency_ms': round(dns_ms + http_ms, 3),
            'latency_scope': 'GNB2_HOST_DNS_TO_HTTP_RESPONSE_NOT_5G_E2E',
            'backend_identity_verified': False,
            'input_merge': row.get('input_merge'),
            'raw_ed_candidate': row.get('raw_ed_candidate'),
            'cpu_capacity_policy': row.get('cpu_capacity_policy'),
            'scientific_valid': False, 'decision_sha256': decision_sha,
            'error': '',
        }
        append_csv(csvpath, record)
        print(json.dumps({
            'status': 'APPLIED_AND_HTTP_VERIFIED' if action == 'WOULD_SWITCH' else 'HOLD_AND_HTTP_VERIFIED',
            'reference_route': current, 'candidate': candidate, 'action': action,
            'applied_destination': expected, 'dns_ip': resolved,
            'http_status': http_status, 'http_latency_ms': round(http_ms, 3),
            'csv': str(csvpath), 'backend_identity_verified': False,
        }), flush=True)
    except Exception:
        # Restore previous local test routing. Shared DNS is never touched.
        save_routing(routing, DESTINATIONS[current])
        if dns_query(DOMAIN) != DESTINATIONS[current]:
            raise RuntimeError('ISOLATED_DNS_ROLLBACK_FAILED')
        raise
    finally:
        udp_server.shutdown()
        tcp_server.shutdown()
        udp_server.server_close()
        tcp_server.server_close()


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(f'BRIDGE_FAIL_CLOSED: {exc}', file=sys.stderr)
        sys.exit(1)
