#!/usr/bin/env python3
"""Isolated DNS in Pod form on gnb-2 (hostNetwork).

Serves controller/mec_dns_isolated.py on 127.0.0.1:15353 UDP+TCP, as the runner does, for one name,
<profile>.face.mec.local., or for all three names when the run is mixed (profile 'mixed', one route per profile).
The route comes from ConfigMap mec-wsm-routing key state.json (written by the core
controller), read through the API every POLL_S, because a mounted ConfigMap volume can lag about a minute.
GET 127.0.0.1:18766/state returns the state being served. Never reads or writes mec-dns-v2 or mec-dns-profile-*.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

APP = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(APP / 'tools' / 'shadow'))
import wsm_prelim_gnb2_runner as runner  # noqa: E402

wsm, DESTS = runner.wsm, runner.DESTS
NAMESPACE = 'mec-task-offloading'
ROUTING_CM = 'mec-wsm-routing'
TARGET_PATH = APP / 'controller' / 'service-target.json'
ROUTING = Path(os.environ.get('ROUTING_FILE', '/run/mec-wsm/routing.txt'))
STATE_PORT = 18766
POLL_S = 0.5
STATE_KEYS = {'run_id', 'profile', 'cycle_id', 'intended', 'applied', 'ip', 'written_utc'}
# Mixed run (scenario S2): every profile at once, one route per profile under 'routes'.
MIXED = 'mixed'
MIXED_KEYS = {'run_id', 'profile', 'cycle_id', 'routes', 'written_utc'}
ROUTE_KEYS = ('intended', 'applied', 'ip')
_lock = threading.Lock()
_state = None
resolver = None


def check_route(route):
    if route['applied'] not in DESTS or route['intended'] not in DESTS:
        raise ValueError('unknown profile or destination')
    if route['ip'] != runner.EXPECTED_IPS[route['applied']]:
        raise ValueError(f"ip {route['ip']} is not the {route['applied']} target")


def validate(state):
    """Trust boundary: only a target IP of the service target is ever served, whatever the ConfigMap says."""
    if isinstance(state, dict) and state.get('profile') == MIXED:
        routes = state.get('routes')
        if (set(state) != MIXED_KEYS or not isinstance(routes, dict) or set(routes) != set(wsm.PROFILES)
                or any(not isinstance(r, dict) or set(r) != set(ROUTE_KEYS) for r in routes.values())):
            raise ValueError(f'mixed state.json keys must be {sorted(MIXED_KEYS)}, routes for {list(wsm.PROFILES)}')
        for route in routes.values():
            check_route(route)
        return state
    if not isinstance(state, dict) or set(state) != STATE_KEYS:
        raise ValueError(f'state.json keys must be {sorted(STATE_KEYS)}')
    if state['profile'] not in wsm.PROFILES:
        raise ValueError('unknown profile or destination')
    check_route(state)
    return state


def routes_of(state):
    """{profile: {cycle_id, intended, applied, ip}} for a single-profile or a mixed state."""
    if state.get('profile') == MIXED:
        return {p: dict(r, cycle_id=state['cycle_id']) for p, r in state['routes'].items()}
    return {state['profile']: {k: state[k] for k in ('cycle_id',) + ROUTE_KEYS}}


def apply(state):
    """Routing files, then the served names, then /state: whoever reads cycle_id from /state already gets its IP."""
    global _state
    mixed, host_routes = state['profile'] == MIXED, {}
    for profile, route in routes_of(state).items():
        path = ROUTING.with_name(f'routing-{profile}.txt') if mixed else ROUTING
        runner.bridge.save_routing(path, route['ip'])
        host_routes[f'{profile}.face.mec.local.'] = str(path)
    resolver.HOST_ROUTES = host_routes
    with _lock:
        _state = dict(state, loaded_utc=runner.iso())


def served(state):
    """Log text of one state: 'CYCLE DEST IP' as before, or 'CYCLE urllc=DEST embb=DEST mmtc=DEST' when mixed."""
    if state['profile'] != MIXED:
        return f"{state['cycle_id']} {state['applied']} {state['ip']}"
    return state['cycle_id'] + ''.join(f" {p}={r['applied']}" for p, r in state['routes'].items())


def poll():
    last_text, last_error = None, None
    while True:
        try:
            cm = wsm.kube('GET', f'/api/v1/namespaces/{NAMESPACE}/configmaps/{ROUTING_CM}')
            text = (cm.get('data') or {}).get('state.json', '')
            if text and text != last_text:
                last_text = text  # an invalid state is reported once, not every poll
                apply(validate(json.loads(text)))
                print(f'SERVING {served(_state)}', flush=True)
            last_error = None
        except Exception as exc:  # an API blip keeps the last route; the controller's DNS check catches a stale one
            if str(exc) != last_error:
                print(f'KEEP LAST STATE: {type(exc).__name__}: {exc}', flush=True)
                last_error = str(exc)
        time.sleep(POLL_S)


class StateHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != '/state':
            self.send_error(404)
            return
        with _lock:
            data = json.dumps(_state).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        pass


def main():
    global resolver
    runner.apply_target(runner.load_target(TARGET_PATH))
    resolver = runner.bridge.import_resolver(APP / 'controller' / 'mec_dns_isolated.py')
    resolver.HOST_ROUTES = {}  # nothing is answered until the controller has written a valid state
    host, port = runner.bridge.HOST, runner.bridge.PORT
    if (host, port) != ('127.0.0.1', 15353):
        raise SystemExit('STOP: isolated DNS is not on 127.0.0.1:15353')
    ROUTING.parent.mkdir(parents=True, exist_ok=True)
    udp = resolver.ThreadingUDPServer((host, port), resolver.UDPHandler)
    tcp = resolver.ThreadingTCPServer((host, port), resolver.TCPHandler)
    state = ThreadingHTTPServer(('127.0.0.1', STATE_PORT), StateHandler)
    for server in (udp, tcp, state):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f'ISOLATED DNS {host}:{port} UDP+TCP, state http://127.0.0.1:{STATE_PORT}/state', flush=True)
    poll()


if __name__ == '__main__':
    main()
