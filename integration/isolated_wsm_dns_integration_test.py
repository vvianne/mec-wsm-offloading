#!/usr/bin/env python3
"""Safe local DNS->HTTP integration test on gNB2, importing existing resolver code.

- Binds DNS only on 127.0.0.1:15353, within the user process.
- Writes temporary routing.txt files only under an ephemeral /tmp directory.
- Does not invoke kubectl, SSH, or Kubernetes PATCH.
- Tests the current diagnostic WSM candidate, then simulated overrides for other MEC roles.
- HTTP /health is a lightweight reachability probe, not inference or 5G UE traffic.
"""
import argparse
import http.client
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import socket
import struct
import tempfile
import threading
import time

HOST = '127.0.0.1'
PORT = 15353
DOMAIN = 'urllc.face.mec.local.'
SERVICE_PORT = 5000
DESTINATIONS = {
    'LOCAL': '172.18.3.31',
    'NEIGHBOR': '172.18.197.139',
    'CORE': '172.18.146.118',
}


def import_resolver(path):
    spec = importlib.util.spec_from_file_location('original_mec_dns_isolated', str(path))
    if not spec or not spec.loader:
        raise RuntimeError('cannot load resolver source')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if getattr(module, 'ISOLATED_MODE', None) is not True:
        raise RuntimeError('refusing non-isolated DNS source')
    if getattr(module, 'EXTERNAL_FORWARDING_ENABLED', None) is not False:
        raise RuntimeError('refusing DNS forwarding')
    return module


def save_routing(path, address):
    ip = str(ipaddress.IPv4Address(address))
    temp = path.with_suffix('.new')
    temp.write_text('127.0.0.1/32=' + ip + '\ndefault=' + ip + '\n', encoding='utf-8')
    os.replace(temp, path)


def dns_query(domain, tcp=False):
    ident = 0x3261
    question = b''.join(bytes([len(label)]) + label.encode('ascii')
                        for label in domain.rstrip('.').split('.')) + b'\x00'
    packet = struct.pack('!HHHHHH', ident, 0x0100, 1, 0, 0, 0) + question + b'\x00\x01\x00\x01'
    if tcp:
        with socket.create_connection((HOST, PORT), timeout=3) as s:
            s.sendall(struct.pack('!H', len(packet)) + packet)
            size = receive_n(s, 2)
            answer = receive_n(s, struct.unpack('!H', size)[0])
    else:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(3)
            s.sendto(packet, (HOST, PORT))
            answer, _ = s.recvfrom(4096)
    if len(answer) < len(packet) + 16:
        raise RuntimeError('DNS response incomplete')
    rxid, flags, questions, count, _, _ = struct.unpack('!HHHHHH', answer[:12])
    if rxid != ident or flags & 0xF or questions != 1 or count != 1:
        raise RuntimeError('DNS unexpected rcode/question/answer count')
    # Known resolver emits a compressed-name A record of exactly four address bytes.
    address = str(ipaddress.IPv4Address(answer[-4:]))
    return address


def receive_n(s, n):
    data = b''
    while len(data) < n:
        part = s.recv(n - len(data))
        if not part:
            raise RuntimeError('truncated DNS TCP response')
        data += part
    return data


def probe_http(address):
    connection = http.client.HTTPConnection(address, SERVICE_PORT, timeout=5)
    try:
        connection.request('GET', '/health', headers={'Host': DOMAIN.rstrip('.'), 'Connection': 'close'})
        response = connection.getresponse()
        content = response.read(1000)
        if response.status != 200:
            raise RuntimeError(f'HTTP {response.status}: {content[:150]!r}')
        parsed = json.loads(content)
        if parsed.get('status') != 'ok':
            raise RuntimeError(f'unexpected health payload: {parsed!r}')
        return response.status
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--decision', type=Path, required=True)
    parser.add_argument('--resolver', type=Path, required=True)
    args = parser.parse_args()
    decision = json.loads(args.decision.read_text(encoding='utf-8'))
    if not isinstance(decision, dict) or decision.get('profile') != 'urllc':
        raise RuntimeError('only URLLC decision supported in this scoped test')
    selected = decision.get('selected_destination')
    if selected not in DESTINATIONS:
        raise RuntimeError('selected destination unknown')
    if decision.get('dns_patch') is not False or decision.get('active_steering_verified') is not False:
        raise RuntimeError('expected un-applied diagnostic shadow decision')
    if decision.get('action') not in ('HOLD', 'WOULD_SWITCH'):
        raise RuntimeError('unexpected shadow action')
    resolver = import_resolver(args.resolver)
    with tempfile.TemporaryDirectory(prefix='skripsi-isolated-dns-') as directory:
        routing = Path(directory) / 'urllc-routing.txt'
        resolver.HOST_ROUTES = {DOMAIN: str(routing)}
        resolver.HOST = HOST
        resolver.PORT = PORT
        save_routing(routing, DESTINATIONS[selected])
        udp_server = resolver.ThreadingUDPServer((HOST, PORT), resolver.UDPHandler)
        tcp_server = resolver.ThreadingTCPServer((HOST, PORT), resolver.TCPHandler)
        try:
            threading.Thread(target=udp_server.serve_forever, daemon=True).start()
            threading.Thread(target=tcp_server.serve_forever, daemon=True).start()
            time.sleep(0.08)
            roles = [selected] + [role for role in DESTINATIONS if role != selected]
            for index, role in enumerate(roles):
                if index:
                    save_routing(routing, DESTINATIONS[role])
                ip_udp = dns_query(DOMAIN)
                ip_tcp = dns_query(DOMAIN, tcp=True)
                expected = DESTINATIONS[role]
                if ip_udp != expected or ip_tcp != expected:
                    raise RuntimeError(f'DNS mismatch for {role}: UDP={ip_udp}, TCP={ip_tcp}, expected={expected}')
                status = probe_http(ip_udp)
                provenance = 'REAL_ED_DECISION_DIAGNOSTIC' if index == 0 else 'MANUAL_SIMULATED_OVERRIDE_NOT_ED'
                print(f'PASS | {provenance} | {role} | DNS_UDP={ip_udp} | DNS_TCP={ip_tcp} | HTTP={status}', flush=True)
            print('PASS: DNS file reload -> DNS answer -> HTTP backend succeeded for all destinations')
            print('NOT PROVEN: actual WSM switching, UE 5G path, live cluster DNS, scientific CPU validity')
            print('SAFETY: resolver bound to 127.0.0.1:15353; temporary files removed; no Kubernetes writes')
        finally:
            udp_server.shutdown()
            tcp_server.shutdown()
            udp_server.server_close()
            tcp_server.server_close()


if __name__ == '__main__':
    main()
