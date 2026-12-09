# Isolated patched copy derived from references/mec-dns-v2/server.py.
# Original SHA256:3ba245b43a660b4b8963473dab75b0eb64c74ba4417298eb8e03663b8a9dc10b
# Reference remains unchanged; first-match preserved, ambiguous overlap rejected.
#!/usr/bin/env python3

import hashlib
import ipaddress
import os
import socket
import socketserver
import struct
import threading

HOST = "127.0.0.1"
PORT = 5353
ISOLATED_MODE = True
EXTERNAL_FORWARDING_ENABLED = False
MAX_ROUTING_BYTES = 65536
MAX_QUERY_BYTES = 4096
TCP_READ_TIMEOUT_S = 2.0
ANSWER_TTL = 10

HOST_ROUTES = {
    "urllc.face.mec.local.": "/etc/mec-dns/urllc-routing.txt",
    "embb.face.mec.local.": "/etc/mec-dns/embb-routing.txt",
    "mmtc.face.mec.local.": "/etc/mec-dns/mmtc-routing.txt",
}

_routing_lock = threading.Lock()
_routing = {}


def parse_routing_text(text, allowed_ips=None):
    """First-match routing.txt; reject ambiguous overlap instead of reordering."""
    if not isinstance(text, str) or "\x00" in text:
        raise ValueError("invalid routing text")
    subnets, default, seen = [], None, set()
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.count("=") != 1:
            raise ValueError("expected CIDR=IPv4 or default=IPv4")
        key, value = (part.strip() for part in line.split("="))
        ip = ipaddress.IPv4Address(value)
        if ip.is_unspecified or ip.is_multicast or str(ip) == "255.255.255.255":
            raise ValueError("individual destination IPv4 required")
        value = str(ip)
        if allowed_ips is not None and value not in allowed_ips:
            raise ValueError("destination is not allowlisted")
        network = None if key == "default" else ipaddress.IPv4Network(key, strict=True)
        if key != "default" and "/" not in key:
            raise ValueError("explicit source CIDR required")
        key = "default" if network is None else str(network)
        if key in seen:
            raise ValueError("duplicate routing key")
        seen.add(key)
        if network is None:
            default = value
            continue
        for previous, destination in subnets:
            if network.overlaps(previous) and destination != value:
                raise ValueError("ambiguous overlapping source CIDRs")
        subnets.append((network, value))
    return {"subnets": subnets, "default": default}


def load_routing(path):
    # Hash the bytes actually parsed, including when mtime/inode/size are equal.
    # Publish only a fully validated table; invalid reads never reuse old routes.
    with _routing_lock:
        try:
            with open(path, "rb") as stream:
                data = stream.read(MAX_ROUTING_BYTES + 1)
            if len(data) > MAX_ROUTING_BYTES:
                raise ValueError("routing file exceeds size limit")
            digest = hashlib.sha256(data).hexdigest()
            current = _routing.get(path)
            if current and current["sha256"] == digest:
                return current
            result = parse_routing_text(data.decode("utf-8"))
            result["sha256"] = digest
            _routing[path] = result
            return result
        except (OSError, ValueError, UnicodeError):
            _routing.pop(path, None)
            return None


def answer_for(source_ip, routing_file):
    table = load_routing(routing_file)
    if table is None:
        return None
    try:
        addr = ipaddress.IPv4Address(source_ip)
    except ValueError:
        return None  # Invalid peer identity never falls back to a route.
    for network, ip in table["subnets"]:
        if addr in network:
            return ip
    return table["default"]


def parse_qname(data, offset):
    labels = []
    start = offset
    while True:
        if offset >= len(data):
            raise ValueError("truncated DNS name")
        length = data[offset]
        offset += 1
        if length == 0:
            break
        # This minimal isolated contract supports one uncompressed question.
        if length > 63 or offset + length > len(data):
            raise ValueError("invalid/compressed question name")
        label = data[offset:offset + length].decode("ascii")
        # Literal dots/backslashes inside a label are data, not separators.
        # Preserve that distinction before matching the managed HOST_ROUTES.
        labels.append(label.replace("\\", "\\\\").replace(".", "\\."))
        offset += length
        if offset - start > 254:
            raise ValueError("DNS name too long")
    return ".".join(labels) + ".", offset


def response_header(query, rcode, question, answers=0):
    flags = struct.unpack("!H", query[2:4])[0] if len(query) >= 4 else 0
    # QR1, echo opcode/RD. No recursion available, so RA0; no AA claim.
    flags = 0x8000 | (flags & 0x7900) | rcode
    return query[:2] + struct.pack("!5H", flags, 1 if question else 0, answers, 0, 0)


def error_response(query, rcode, question=b""):
    if len(query) < 2:
        return None  # Cannot recover transaction identity.
    return response_header(query, rcode, question) + question


def build_a_response(query, qname_raw_len, ip):
    question = query[12:12 + qname_raw_len + 4]
    answer = (b"\xc0\x0c" + b"\x00\x01\x00\x01"
              + struct.pack("!I", ANSWER_TTL) + b"\x00\x04"
              + ipaddress.IPv4Address(ip).packed)
    return response_header(query, 0, question, 1) + question + answer


def resolve_query(data, client_ip):
    if len(data) < 12 or len(data) > MAX_QUERY_BYTES:
        return error_response(data, 1)
    _, flags, qd, an, ns, ar = struct.unpack("!6H", data[:12])
    if qd != 1 or an != 0 or ns != 0:
        return error_response(data, 1)
    try:
        qname, name_end = parse_qname(data, 12)
        if name_end + 4 > len(data):
            raise ValueError("truncated question fields")
        qtype, qclass = struct.unpack("!HH", data[name_end:name_end + 4])
        question = data[12:name_end + 4]
    except (ValueError, UnicodeError, struct.error):
        return error_response(data, 1)
    if (flags >> 11) & 15:
        return error_response(data, 4, question)
    if flags & 0x86cf:  # QR, AA, TC, RA, reserved Z, or request RCODE.
        return error_response(data, 1, question)
    if ar:
        return error_response(data, 4, question)  # EDNS/additional contract not implemented.
    if name_end + 4 != len(data):
        return error_response(data, 1, question)
    if qclass != 1:
        return error_response(data, 4, question)
    qname = qname.lower()
    if qname not in HOST_ROUTES:
        return error_response(data, 5, question)
    if qtype != 1:
        return error_response(data, 4, question)
    ip = answer_for(client_ip, HOST_ROUTES[qname])
    if ip is None:
        return error_response(data, 2, question)
    return build_a_response(data, name_end - 12, ip)


class UDPHandler(socketserver.BaseRequestHandler):
    def handle(self):
        data, sock = self.request

        response = resolve_query(
            data,
            self.client_address[0]
        )

        if response:
            sock.sendto(
                response,
                self.client_address
            )


class ThreadingUDPServer(
    socketserver.ThreadingMixIn,
    socketserver.UDPServer
):
    allow_reuse_address = True
    daemon_threads = True


class TCPHandler(socketserver.BaseRequestHandler):

    def handle(self):
        try:
            self.request.settimeout(TCP_READ_TIMEOUT_S)
            length_bytes = self._recv_exact(2)

            if not length_bytes:
                return

            length = struct.unpack(
                "!H",
                length_bytes
            )[0]

            if not 1 <= length <= MAX_QUERY_BYTES:
                return
            data = self._recv_exact(length)

            if not data:
                return

        except Exception:
            return

        response = resolve_query(
            data,
            self.client_address[0]
        )

        if response:
            try:
                self.request.sendall(
                    struct.pack(
                        "!H",
                        len(response)
                    ) + response
                )

            except Exception:
                pass

    def _recv_exact(self, n):
        buf = b""

        while len(buf) < n:
            chunk = self.request.recv(
                n - len(buf)
            )

            if not chunk:
                return None

            buf += chunk

        return buf


class ThreadingTCPServer(
    socketserver.ThreadingMixIn,
    socketserver.TCPServer
):
    allow_reuse_address = True
    daemon_threads = True


def main():
    for path in HOST_ROUTES.values():
        load_routing(path)

    udp_server = ThreadingUDPServer(
        (HOST, PORT),
        UDPHandler
    )

    tcp_server = ThreadingTCPServer(
        (HOST, PORT),
        TCPHandler
    )

    print(
        f"mec-dns-isolated listening on "
        f"{HOST}:{PORT} UDP+TCP",
        flush=True,
    )

    print(
        f"managed hosts: "
        f"{list(HOST_ROUTES.keys())}",
        flush=True,
    )

    threading.Thread(
        target=udp_server.serve_forever,
        daemon=True,
    ).start()

    tcp_server.serve_forever()


if __name__ == "__main__":
    main()
