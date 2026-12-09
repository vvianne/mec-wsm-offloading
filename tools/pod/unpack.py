#!/usr/bin/env python3
"""Unpack code ConfigMap mec-wsm-code (flat keys, '/' stored as '__') into a directory; every file must match
its sha256 in BUNDLE.json. Run as the first step of each Pod: python3 unpack.py /bundle /app"""
import hashlib
import json
import sys
from pathlib import Path


def unpack(src, dst):
    src, dst = Path(src), Path(dst)
    bundle = json.loads((src / 'BUNDLE.json').read_text(encoding='utf-8'))
    for rel, sha in bundle['files'].items():
        data = (src / rel.replace('/', '__')).read_bytes()
        if hashlib.sha256(data).hexdigest() != sha:
            raise SystemExit(f'STOP: {rel} does not match BUNDLE.json')
        out = dst / rel
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(data)
    (dst / 'BUNDLE.json').write_text(json.dumps(bundle, indent=1, sort_keys=True), encoding='utf-8')
    return bundle


if __name__ == '__main__':
    b = unpack(sys.argv[1], sys.argv[2])
    print(f"BUNDLE {b['source']} {b['git_commit']} {len(b['files'])} files", flush=True)
