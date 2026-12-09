#!/usr/bin/env python3
"""Latency probe in Pod form on gnb-2 (hostNetwork).

Same pattern as the original mec-latency-probe Pod (an HTTP endpoint on the edge node that the core controller
pulls), as a new object with a new name and port; the original Pod is not used or changed.
  GET /rtt?samples=N&domain=D  runs runner.collect_rtt here, so the probes are exactly the gnb-2 runner's
  GET /dns?domain=D            /state of the isolated DNS Pod plus its UDP and TCP answers on this host's loopback
Read-only: sends /health probes and DNS queries, writes nothing.
"""
from __future__ import annotations

import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

APP = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(APP / 'tools' / 'shadow'))
import wsm_prelim_gnb2_runner as runner  # noqa: E402

TARGET_PATH = APP / 'controller' / 'service-target.json'
STATE_URL = 'http://127.0.0.1:18766/state'
DOMAINS = {f'{p}.face.mec.local.' for p in runner.wsm.PROFILES}
_probe_lock = threading.Lock()  # overlapping probe rounds would load the sites twice and mix their timing


def domain_of(query):
    domain = query.get('domain', [''])[0]
    if domain not in DOMAINS:
        raise ValueError(f'domain must be one of {sorted(DOMAINS)}')
    return domain


def rtt(query):
    samples, domain = int(query.get('samples', ['0'])[0]), domain_of(query)
    if not 1 <= samples <= 5:
        raise ValueError('samples must be 1..5')
    if not _probe_lock.acquire(blocking=False):
        return 409, {'error': 'probe round already running', 'rows': []}
    rows = []
    try:
        _, latency = runner.collect_rtt(samples, domain, rows, None, runner.TARGET['probe_spread_s'])
    except Exception as exc:  # failed probes are rows too; the controller logs them and blocks the cycle
        return 503, {'error': f'{type(exc).__name__}: {exc}', 'rows': rows}
    finally:
        _probe_lock.release()
    return 200, {'rows': rows, 'latency': latency, 'latency_signal': runner.TARGET['latency_signal'],
                 'probe_spread_s': runner.TARGET['probe_spread_s'], 'source_site': 'gnb2'}


def dns(query):
    domain, out = domain_of(query), {}
    try:
        with urlopen(STATE_URL, timeout=2) as reply:
            out['state'] = json.load(reply)
    except Exception as exc:
        out['state'], out['state_error'] = None, f'{type(exc).__name__}: {exc}'
    for name, tcp in (('udp', False), ('tcp', True)):
        try:
            out[name] = runner.bridge.dns_query(domain, tcp=tcp)
        except Exception as exc:
            out[name], out[f'{name}_error'] = None, f'{type(exc).__name__}: {exc}'
    return 200, out


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        route = {'/rtt': rtt, '/dns': dns}.get(url.path)
        if route is None:
            self.send_error(404)
            return
        try:
            code, body = route(parse_qs(url.query))
        except ValueError as exc:
            code, body = 400, {'error': str(exc)}
        data = json.dumps(body).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        print(f'[PROBE] {self.client_address[0]} ' + fmt % args, flush=True)


def main():
    runner.apply_target(runner.load_target(TARGET_PATH))
    host, port = os.environ['HOST_IP'], int(os.environ.get('PROBE_PORT', '18082'))  # node IP only, never 0.0.0.0
    server = ThreadingHTTPServer((host, port), Handler)
    print(f'PROBE (read-only) http://{host}:{port}/rtt and /dns', flush=True)
    server.serve_forever()


if __name__ == '__main__':
    main()
