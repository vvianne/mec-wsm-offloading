"""Offline load-profile service (urllc / mmtc via /task, eMBB via /detect).

CPU accounting: every per-request CPU number is time.thread_time() (CPU of the
serving thread only). time.process_time() is process-wide and, with 16 gunicorn
threads, includes other requests' CPU, so it is NOT reported as per-request CPU.
thread_time() is also the stopping condition of the busy loop.

payload_bytes contract: it is validated against the real request. The raw body
must be at least payload_bytes long (clients pad with any extra JSON field, e.g.
"pad"). payload_bytes_received is always the real raw body length, JSON envelope
included, so it is >= payload_bytes.
"""
import os
import time
import uuid

from flask import Flask, abort, jsonify, request

app = Flask(__name__)

PROFILES = ("urllc", "mmtc")
# Upper bounds from the task spec.
LIMITS = {"cpu_ms": 1000, "payload_bytes": 1_000_000, "resp_bytes": 1_000_000}
# 1 MB payload + 4 KiB for the JSON envelope (4 keys is ~100 B) and extra fields.
MAX_BODY = LIMITS["payload_bytes"] + 4096
# Set per Deployment (env BACKEND_ID); attribution stays UNKNOWN if unset, never guessed.
BACKEND_ID = os.environ.get("BACKEND_ID", "UNKNOWN")


def _num(body, key, integer):
    v = body.get(key)
    ok = isinstance(v, int) if integer else isinstance(v, (int, float))
    if not ok or isinstance(v, bool):
        raise ValueError(f"{key} must be {'an integer' if integer else 'a number'}")
    if not 0 <= v <= LIMITS[key]:
        raise ValueError(f"{key} must be within 0..{LIMITS[key]}")
    return v


def _spin(n):
    for _ in range(n):
        pass


def _calibrate():
    # Loop iterations per ms, measured once at import on an idle worker.
    n, best = 200_000, 0.0
    for _ in range(5):
        t0 = time.perf_counter()
        _spin(n)
        dt = time.perf_counter() - t0
        if dt > 0:
            best = max(best, n / (dt * 1000))
    return best or 10_000.0


_ITERS_PER_MS = _calibrate()
_MIN_ITERS = max(1, int(_ITERS_PER_MS * 0.005))  # ~5 us: worst-case overshoot
_MAX_CHUNK_MS = 1.0  # cap so a slower-than-calibrated CPU overshoots by <= ~1 chunk


def _busy(cpu_ms):
    """Burn cpu_ms of THIS thread's CPU; return the thread CPU actually used (ms).

    thread_time() is a syscall, so it is read once per chunk, not per iteration.
    Each chunk is ~half of the remaining time, capped at _MAX_CHUNK_MS, so a
    1000 ms task needs ~1000 reads (~1 per ms) instead of one per iteration.
    The rate is re-estimated from each long chunk, so a wrong initial rate
    (e.g. a CPU slower under load than at import) cannot cause a large overshoot.
    """
    rate = _ITERS_PER_MS
    t0 = prev = time.thread_time()
    last_n = 0
    target = cpu_ms / 1000
    while True:
        now = time.thread_time()
        used = now - t0
        left = target - used
        if left <= 0:
            return used * 1000
        if now - prev > 50e-6 and last_n:
            rate = last_n / ((now - prev) * 1000)
        prev = now
        last_n = max(_MIN_ITERS, int(min(left * 1000 * 0.5, _MAX_CHUNK_MS) * rate))
        _spin(last_n)


@app.errorhandler(413)
def too_large(_e):
    return jsonify(error=f"request body exceeds {MAX_BODY} bytes"), 413


@app.get("/health")
def health():
    return jsonify(status="ok")


@app.post("/task")
def task():
    # Per-request limit (not app-wide: /detect uploads are not capped). Werkzeug
    # rejects an oversize Content-Length before reading and caps unknown-length
    # (chunked) bodies while reading, so a 50 MB body is never buffered.
    request.max_content_length = MAX_BODY
    raw = request.get_data()
    # Chunked bodies have no Content-Length; Werkzeug then stops reading at the
    # limit and returns the truncated bytes instead of raising.
    if len(raw) >= MAX_BODY:
        abort(413)
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify(error="body must be a JSON object"), 400
    try:
        if body.get("profile") not in PROFILES:
            raise ValueError("profile must be 'urllc' or 'mmtc'")
        cpu_ms = _num(body, "cpu_ms", False)
        payload_bytes = _num(body, "payload_bytes", True)
        resp_bytes = _num(body, "resp_bytes", True)
        if payload_bytes > len(raw):
            raise ValueError(
                f"payload_bytes={payload_bytes} but request body is only {len(raw)} bytes"
            )
    except ValueError as e:
        return jsonify(error=str(e)), 400

    wall0 = time.perf_counter()
    cpu_actual = _busy(cpu_ms)
    return jsonify(
        profile=body["profile"],
        backend_id=BACKEND_ID,
        pod=os.environ.get("HOSTNAME", "UNKNOWN"),
        request_id=str(uuid.uuid4()),
        cpu_ms_requested=cpu_ms,
        cpu_ms_actual=cpu_actual,
        cpu_clock="thread_time",
        wall_ms=(time.perf_counter() - wall0) * 1000,
        payload_bytes_received=len(raw),
        resp_padding="x" * resp_bytes,
    )


# --- eMBB: same logic as experiments/benchmark_face_detection/app.py ---
# Imported lazily so /task works (and tests run) without OpenCV installed.
_cascade = None


def _get_cascade():
    global _cascade
    if _cascade is None:
        import cv2

        _cascade = cv2.CascadeClassifier(
            cv2.data.haarcascades + "haarcascade_frontalface_default.xml"
        )
    return _cascade


@app.post("/detect")
def detect():
    import cv2
    import numpy as np

    if "image" not in request.files:
        return jsonify(error="missing 'image' file field"), 400
    data = request.files["image"].read()
    image = cv2.imdecode(np.frombuffer(data, np.uint8), cv2.IMREAD_COLOR)
    if image is None:
        return jsonify(error="could not decode image"), 400
    gray = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)
    faces = _get_cascade().detectMultiScale(
        gray, scaleFactor=1.1, minNeighbors=5, minSize=(30, 30)
    )
    return jsonify(
        face_count=len(faces),
        faces=[
            {"x": int(x), "y": int(y), "w": int(w), "h": int(h)}
            for (x, y, w, h) in faces
        ],
    )
