import os
import json
import ssl
import hashlib
import time
import uuid
import math
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
if __package__:
    from .experiment_logger import append_event
else:
    from experiment_logger import append_event

SOURCE_KEY = "172.16.20.128/32"
LATENCY_PROBE_URL = "http://10.34.7.38:18081/metrics"

# Decision parameters come from one hashed policy file (prosedur F2 P10).
# Hash is over canonical JSON, so CRLF/LF checkouts give the same value.
POLICY_FILE = "parameter-policy.json"
_POLICY = json.loads(
    (Path(__file__).with_name(POLICY_FILE)).read_text(encoding="utf-8")
)


def check_weight_constraints(policy):
    """Refuse a policy whose profile weights break weight_constraints (pilot 6-7 Nov)."""
    w_max = policy.get("weight_constraints", {}).get("w_latency_max")
    for profile, w in policy["profile_weights"].items():
        if not math.isclose(w["latency"] + w["cpu"], 1.0, abs_tol=1e-9):
            raise ValueError(f"{profile}: latency + cpu weight must be 1")
        if w_max is not None and w["latency"] > w_max:
            raise ValueError(f"{profile}: w_latency {w['latency']} > w_latency_max {w_max}")


check_weight_constraints(_POLICY)
POLICY_SHA256 = hashlib.sha256(
    json.dumps(_POLICY, sort_keys=True, separators=(",", ":")).encode()
).hexdigest()

INTERVAL = _POLICY["interval_s"]
MIN_DWELL = _POLICY["min_dwell_s"]
HYSTERESIS = _POLICY["hysteresis"]
CONFIRM_CYCLES = _POLICY["confirm_cycles"]
# same_candidate (older policies): a candidate change restarts confirmation. any_candidate (current policy):
# NEIGHBOR and CORE stay near-tied under equal background load, so a flip between them no longer resets it.
CONFIRM_RULE = _POLICY.get("confirm_rule", "same_candidate")
if CONFIRM_RULE not in ("same_candidate", "any_candidate"):
    raise ValueError(f"unknown confirm_rule {CONFIRM_RULE!r}")
EWMA_ALPHA = _POLICY["ewma_alpha"]

CPU_LIMIT = _POLICY["cpu_limit_cores"]

# 0.0 in the current policy: only an exact tie counts as a tie.
EPSILON_TIE = _POLICY["epsilon_tie"]
LAT_REF = _POLICY["lat_ref_ms"]
# Moving the foreground shifts cost by s on both sites; relative hysteresis alone let that self-load ping-pong.
DELTA_ABS = _POLICY["delta_abs"]
# A lagging EWMA can pick a site the latest raw costs no longer rank best.
EPS_RAW = _POLICY["eps_raw"]
# Which measurement the latency input is; lat_ref_ms is only meaningful for it. Absent = HTTP /health (older policies).
LATENCY_SIGNAL = _POLICY.get("latency_signal", "health")

# Offline validation phase: environment variables cannot enable writes.
PATCH_ENABLED = False

TARGETS = {
    "LOCAL": "172.18.144.34",
    "NEIGHBOR": "172.18.6.65",
    "CORE": "172.18.146.118",
}

VARIANTS = {
    "LOCAL": "edge",
    "NEIGHBOR": "gnb1",
    "CORE": "core",
}

PROFILES = (
    "urllc",
    "embb",
    "mmtc",
)

# Proposed research weights; not official 3GPP/ITU values.
WEIGHT_CONFIG_ID = _POLICY["weight_config_id"]
LEGACY_WEIGHTS = _POLICY["legacy_weights"]
PROFILE_WEIGHTS = _POLICY["profile_weights"]

ROUTING_PATHS = {
    "urllc": (
        "/api/v1/namespaces/open5gs/"
        "configmaps/"
        "mec-dns-profile-urllc-test"
    ),
    "embb": (
        "/api/v1/namespaces/open5gs/"
        "configmaps/"
        "mec-dns-profile-embb-test"
    ),
    "mmtc": (
        "/api/v1/namespaces/open5gs/"
        "configmaps/"
        "mec-dns-profile-mmtc-test"
    ),
}


def kube(method, path, body=None):
    host = os.environ[
        "KUBERNETES_SERVICE_HOST"
    ]

    port = os.environ.get(
        "KUBERNETES_SERVICE_PORT_HTTPS",
        "443",
    )

    with open(
        "/var/run/secrets/kubernetes.io/"
        "serviceaccount/token"
    ) as f:
        token = f.read().strip()

    headers = {
        "Authorization":
            f"Bearer {token}",
        "Accept":
            "application/json",
    }

    data = None

    if body is not None:
        data = json.dumps(
            body
        ).encode()

        headers[
            "Content-Type"
        ] = (
            "application/"
            "merge-patch+json"
        )

    req = urllib.request.Request(
        f"https://{host}:{port}{path}",
        data=data,
        headers=headers,
        method=method,
    )

    ctx = ssl.create_default_context(
        cafile=(
            "/var/run/secrets/"
            "kubernetes.io/"
            "serviceaccount/ca.crt"
        )
    )

    with urllib.request.urlopen(
        req,
        context=ctx,
        timeout=15,
    ) as r:
        return json.loads(r.read())


def cpu_cores(value):
    if value.endswith("n"):
        return (
            float(value[:-1])
            / 1e9
        )

    if value.endswith("u"):
        return (
            float(value[:-1])
            / 1e6
        )

    if value.endswith("m"):
        return (
            float(value[:-1])
            / 1e3
        )

    return float(value)


def get_cpu(*, config=None, source_site=None, pods=None, metrics=None, now=None):
    if config is not None:
        # New placement/replica contract: explicit snapshots only in this phase.
        # Missing snapshots must never fall through to legacy Kubernetes I/O.
        if pods is None or metrics is None or now is None:
            raise ValueError("offline CPU snapshots and evaluation timestamp required")
        from .offline import validate_config, cpu_metrics_for_source
        validate_config(config)
        return cpu_metrics_for_source(config, source_site, pods, metrics, now)
    data = kube(
        "GET",
        "/apis/metrics.k8s.io/"
        "v1beta1/"
        "namespaces/open5gs/"
        "pods",
    )

    result = {}

    for pod in data["items"]:
        labels = (
            pod["metadata"].get(
                "labels",
                {},
            )
        )

        if (
            labels.get("app")
            != "face-detection"
        ):
            continue

        variant = labels.get(
            "variant"
        )

        for site, wanted in (
            VARIANTS.items()
        ):
            if variant == wanted:
                used = sum(
                    cpu_cores(
                        c["usage"][
                            "cpu"
                        ]
                    )
                    for c in (
                        pod[
                            "containers"
                        ]
                    )
                )

                result[site] = min(
                    used / CPU_LIMIT,
                    1.0,
                )

    missing = (
        set(TARGETS)
        - set(result)
    )

    if missing:
        raise RuntimeError(
            "missing CPU metrics: "
            f"{sorted(missing)}"
        )

    return result


def get_latency(*, config=None, source_site=None, payload=None, now=None):
    if config is not None:
        if payload is None or now is None:
            raise ValueError("offline latency payload and evaluation timestamp required")
        from .offline import validate_config, latency_metrics_for_source
        validate_config(config)
        return latency_metrics_for_source(config, source_site, payload, now)
    with urllib.request.urlopen(
        LATENCY_PROBE_URL,
        timeout=30,
    ) as r:
        data = json.loads(
            r.read()
        )

    if "error" in data:
        raise RuntimeError(
            data["error"]
        )

    return {
        site: float(
            data["latency"][
                site
            ]["median_ms"]
        )
        for site in TARGETS
    }


def update_ewma(
    previous,
    current,
):
    if previous is None:
        return dict(current)

    return {
        site: (
            EWMA_ALPHA
            * current[site]
            + (1 - EWMA_ALPHA)
            * previous[site]
        )
        for site in TARGETS
    }


def weights_for_profile(profile):
    if profile is None:
        weights = LEGACY_WEIGHTS
    elif profile in PROFILE_WEIGHTS:
        weights = PROFILE_WEIGHTS[profile]
    else:
        append_event("PROFILE_WEIGHT_ERROR", active_profile=profile,
                     weight_config_id=WEIGHT_CONFIG_ID, reason="unknown_profile")
        raise ValueError(f"unknown service profile: {profile!r}")
    try:
        latency, cpu = weights["latency"], weights["cpu"]
        if (type(latency) not in (int, float) or type(cpu) not in (int, float)
                or not math.isfinite(latency) or not math.isfinite(cpu)
                or latency < 0 or cpu < 0 or not math.isclose(latency + cpu, 1.0,
                                                             rel_tol=0.0, abs_tol=1e-12)):
            raise ValueError("weights must be finite, nonnegative, and sum to one")
    except (KeyError, TypeError) as error:
        raise ValueError("invalid profile weights") from error
    return dict(weights)


def apply_tie_rule(costs, best_cost):
    """Prosedur F2 P4: among sites within EPSILON_TIE of best_cost, take the first
    in TARGETS order (LOCAL, NEIGHBOR, CORE). Returns (site, tie_applied)."""
    tied = [site for site in TARGETS if costs[site] - best_cost <= EPSILON_TIE]
    return tied[0], len(tied) > 1


def calculate(
    profile,
    cpu,
    latency,
    *, graph_out=None,
):
    weights = weights_for_profile(profile)

    # WSM needs finite, nonnegative criteria; NaN/inf/negative must block, never select (audit-graph.md).
    for site in TARGETS:
        for name, value in (("latency", latency[site]), ("cpu", cpu[site])):
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                raise ValueError(f"{name}[{site}] must be finite and >= 0, got {value!r}")

    w_latency = (
        weights["latency"]
    )

    w_cpu = (
        weights["cpu"]
    )

    graph = {
        "SOURCE": [],
        "LOCAL": [],
        "NEIGHBOR": [],
        "CORE": [],
        "DONE": [],
    }

    costs = {}

    for site in TARGETS:
        latency_part = (
            w_latency
            * latency[site]
            / LAT_REF
        )

        cpu_part = (
            w_cpu
            * cpu[site]
        )

        costs[site] = (
            latency_part
            + cpu_part
        )

        graph[
            "SOURCE"
        ].append(
            (
                site,
                latency_part,
            )
        )

        graph[
            site
        ].append(
            (
                "DONE",
                cpu_part,
            )
        )

    # graph_out kept only for the decision-log schema ('graph' field): per-site WSM components.
    if graph_out is not None:
        graph_out.update(graph)

    # WSM: lowest weighted sum wins; ties in TARGETS order (prosedur F2 P4).
    best, _ = apply_tie_rule(costs, min(costs.values()))
    return (
        best,
        costs[best],
        costs,
    )


def get_routing(profile):
    cm = kube(
        "GET",
        ROUTING_PATHS[
            profile
        ],
    )

    routing = (
        cm["data"][
            "routing.txt"
        ]
    )

    current_ip = None

    for line in (
        routing.splitlines()
    ):
        if line.startswith(
            SOURCE_KEY + "="
        ):
            current_ip = (
                line.split(
                    "=",
                    1,
                )[1]
            )
            break

    current_site = None

    for site, ip in (
        TARGETS.items()
    ):
        if ip == current_ip:
            current_site = site
            break

    return (
        routing,
        current_site,
    )


def patch_routing(
    profile,
    routing,
    selected,
    decision_id=None,
):
    if not PATCH_ENABLED:
        raise RuntimeError("DNS patch disabled during offline controller validation")
    wanted = (
        f"{SOURCE_KEY}="
        f"{TARGETS[selected]}"
    )

    lines = (
        routing.splitlines()
    )

    replaced = False

    for i, line in enumerate(
        lines
    ):
        if line.startswith(
            SOURCE_KEY + "="
        ):
            lines[i] = wanted
            replaced = True
            break

    if not replaced:
        lines.insert(
            0,
            wanted,
        )

    new = (
        "\n".join(lines)
        + "\n"
    )

    kube(
        "PATCH",
        ROUTING_PATHS[
            profile
        ],
        {
            "data": {
                "routing.txt": new
            }
        },
    )


    append_event(
        "ROUTING_CONFIG_PATCHED",
        decision_id=decision_id,
        service_profile=profile,
        applied_destination=selected,
        target_ip=TARGETS[selected],
    )


def record_final_decision(
    decision_id, profile, current, candidate,
    action, reason, improvement=None,
):
    append_event(
        "DECISION_FINALIZED",
        decision_id=decision_id,
        service_profile=profile,
        previous_destination=current,
        selected_candidate=candidate,
        decision=action,
        reason=reason,
        configured_destination=(
            candidate if action == "SWITCH" else current
        ),
        improvement_ratio=improvement,
    )


def stabilize(current, candidate, candidate_cost, costs, state, now, raw_costs=None):
    """Original PATCH=false gates, without I/O; mutate pending state only.

    raw_costs: this cycle's unsmoothed costs. The candidate must be within EPS_RAW of the
    cheapest raw cost. None skips that gate, for callers that smooth inputs
    instead of costs (offline.py) or replay older policies.

    A WOULD_SWITCH never applies DNS or advances last_switch. The observed
    current route remains input from the caller on the next periodic cycle.
    """
    if current is None:
        state["pending_candidate"] = None
        state["pending_count"] = 0
        return "WOULD_SWITCH", "no_current_route", None
    if candidate == current:
        state["pending_candidate"] = None
        state["pending_count"] = 0
        return "HOLD", "current_is_best", None
    improvement = (costs[current] - candidate_cost) / costs[current]
    if improvement < HYSTERESIS:
        state["pending_candidate"] = None
        state["pending_count"] = 0
        return "HOLD", "hysteresis", improvement
    if costs[current] - candidate_cost < DELTA_ABS:
        state["pending_candidate"] = None
        state["pending_count"] = 0
        return "HOLD", "delta_abs", improvement
    if raw_costs is not None and raw_costs[candidate] - min(raw_costs.values()) > EPS_RAW:
        state["pending_candidate"] = None
        state["pending_count"] = 0
        return "HOLD", "raw_disagree", improvement
    # Same as gap_replay.replay(any_candidate=...): count resets above leave 0, so +1 restarts at 1.
    if candidate == state["pending_candidate"] or CONFIRM_RULE == "any_candidate":
        state["pending_count"] += 1
    else:
        state["pending_count"] = 1
    state["pending_candidate"] = candidate
    if now - state["last_switch"] < MIN_DWELL:
        return "HOLD", "dwell", improvement
    if state["pending_count"] < CONFIRM_CYCLES:
        return "HOLD", "confirmation", improvement
    state["pending_candidate"] = None
    state["pending_count"] = 0
    return "WOULD_SWITCH", "confirmed_improvement", improvement


def main():
    # main() is not the experiment path (PATCH off); get_latency() reads the probe pod's /health median,
    # scaled by lat_ref_ms of LATENCY_SIGNAL.
    # EWMA object is the weighted cost per profile (same as the gNB2 runner).
    ewma_costs = {}

    states = {}

    for profile in PROFILES:
        states[profile] = {
            "pending_candidate":
                None,
            "pending_count":
                0,
            "last_switch":
                (
                    time.monotonic()
                    - MIN_DWELL
                ),
        }

    print(
        "profile runtime v1 starting",
        flush=True,
    )

    print(
        f"PATCH_ENABLED="
        f"{PATCH_ENABLED}",
        flush=True,
    )

    while True:
        cycle_start = time.monotonic()
        cycle_start_ts = datetime.now(timezone.utc).isoformat()
        try:
            raw_cpu = get_cpu()
            raw_latency = (
                get_latency()
            )

            print(
                "\n=== METRICS ===",
                flush=True,
            )

            for site in TARGETS:
                print(
                    f"{site}: "
                    f"lat="
                    f"{raw_latency[site]:.3f}ms "
                    f"cpu="
                    f"{raw_cpu[site]*100:.2f}%",
                    flush=True,
                )

            for profile in PROFILES:
              try:
                state = (
                    states[profile]
                )

                raw_winner, _, raw_costs = calculate(
                    profile,
                    raw_cpu,
                    raw_latency,
                )
                costs = update_ewma(ewma_costs.get(profile), raw_costs)
                candidate, tie_applied = apply_tie_rule(costs, min(costs.values()))
                candidate_cost = costs[candidate]

                routing, current = (
                    get_routing(
                        profile
                    )
                )

                decision_id = uuid.uuid4().hex

                append_event(
                    "DECISION_EVALUATED",
                    decision_id=decision_id,
                    service_profile=profile,
                    active_profile=profile,
                    w_comm=PROFILE_WEIGHTS[profile]["latency"],
                    w_comp=PROFILE_WEIGHTS[profile]["cpu"],
                    weight_config_id=WEIGHT_CONFIG_ID,
                    policy_sha256=POLICY_SHA256,
                    raw_cpu_ratio=raw_cpu,
                    raw_latency_ms=raw_latency,
                    normalized_latency={
                        site: raw_latency[site] / LAT_REF
                        for site in TARGETS
                    },
                    normalized_cpu=raw_cpu,
                    raw_winner=raw_winner,
                    raw_costs=raw_costs,
                    candidate_costs=costs,
                    selected_candidate=candidate,
                    selected_cost=candidate_cost,
                    current_destination=current,
                    profile_weights=PROFILE_WEIGHTS[profile],
                    latency_reference_ms=LAT_REF,
                    patch_enabled=PATCH_ENABLED,
                    mode="dry_run",
                    tie_applied=tie_applied,
                )

                decision_now = time.monotonic()
                elapsed = (
                    decision_now
                    - state[
                        "last_switch"
                    ]
                )

                print(
                    f"\n=== PROFILE "
                    f"{profile.upper()} ===",
                    flush=True,
                )

                for site in TARGETS:
                    print(
                        f"{site}: "
                        f"cost="
                        f"{costs[site]:.4f}",
                        flush=True,
                    )

                print(
                    f"current={current} "
                    f"candidate="
                    f"{candidate} "
                    f"dwell="
                    f"{elapsed:.1f}s",
                    flush=True,
                )

                action, reason, improvement = stabilize(
                    current, candidate, candidate_cost, costs,
                    state, decision_now, raw_costs,
                )
                print(f"decision={action} reason={reason}", flush=True)
                record_final_decision(
                    decision_id, profile, current, candidate,
                    action, reason, improvement,
                )
                ewma_costs[profile] = costs  # commit smoothing only after a full decision
              except Exception as e:
                # Blocked, never silent: other profiles still run this cycle.
                print(f"BLOCKED {profile}: {e}", flush=True)
                append_event(
                    "DECISION_BLOCKED",
                    service_profile=profile,
                    reason=f"{type(e).__name__}: {e}",
                    mode="dry_run",
                    policy_sha256=POLICY_SHA256,
                )

        except Exception as e:
            print(
                f"ERROR: {e}",
                flush=True,
            )
            append_event(
                "CYCLE_BLOCKED",
                reason=f"{type(e).__name__}: {e}",
                mode="dry_run",
                policy_sha256=POLICY_SHA256,
            )

        # Fixed period (F2 P5): sleep only the remainder; log overruns, never skip silently.
        duration = time.monotonic() - cycle_start
        append_event(
            "CYCLE_TIMING",
            cycle_start_ts=cycle_start_ts,
            cycle_end_ts=datetime.now(timezone.utc).isoformat(),
            cycle_duration_ms=round(duration * 1000, 3),
            interval_s=INTERVAL,
            overrun=duration > INTERVAL,
            policy_sha256=POLICY_SHA256,
        )
        time.sleep(max(0.0, INTERVAL - duration))


if __name__ == "__main__":
    main()
