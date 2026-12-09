"""Tahap B log schema v1: one JSONL file per log kind plus manifest.json. See docs/log-schema.md.

Rows must carry exactly these fields (no missing, no extra), so every latency definition
can be recomputed from raw data. Unknown or failed values are null, never omitted.
"""
SCHEMA_VERSION = 1
SCHEMA_V2 = 2  # Tahap C v2 runs: same files, more fields per request row

FIELDS = {
    "probe": (
        "schema_version", "run_id", "cycle_id", "probe_id", "timestamp_utc", "source_site",
        "destination", "backend_id", "url", "time_connect_ms", "time_starttransfer_ms",
        "time_total_ms", "queue_ms", "status", "http_status", "error", "sample_age_s",
    ),
    "cpu": (
        "schema_version", "run_id", "cycle_id", "timestamp_utc", "sample_timestamp_utc", "pod",
        "destination", "backend_id", "millicores", "window_s", "sample_age_s", "origin",
    ),
    "decision": (
        "schema_version", "run_id", "cycle_id", "timestamp_utc", "profile", "policy_sha256",
        "latency_definition", "latency_ms", "cpu_ratio", "max_input_age_s",
        "latency_norm", "cpu_norm", "latency_cost", "cpu_cost", "raw_cost", "ewma_cost",
        "raw_winner", "candidate", "candidate_cost", "tie_applied", "current_destination",
        "action", "reason", "improvement", "pending_candidate", "pending_count",
        "dwell_elapsed_s", "intended_destination", "effective_destination", "mode",
    ),
    "request": (
        "schema_version", "run_id", "request_id", "cycle_id", "phase", "profile",
        "timestamp_utc", "dns_qname", "dns_answer", "dns_rcode", "intended_destination",
        "backend_id", "target", "time_connect_ms", "time_starttransfer_ms", "time_total_ms",
        "http_status", "outcome", "error",
    ),
    # one row per open-loop arrival: offered schedule vs what was sent, and to which target
    "load": (
        "schema_version", "run_id", "load_id", "timestamp_utc", "t_sched_offset_s", "target",
        "http_status", "outcome", "time_total_ms", "error",
    ),
    "manifest": (
        "schema_version", "run_id", "dataset_label", "started_utc", "ended_utc", "deadline_utc",
        "git_commit", "git_dirty", "script_sha256", "config", "config_sha256", "policy_sha256",
        "controller_sha256", "node_conditions", "guard", "invalid_run_criteria", "invalid_run_events",
        "files",
    ),
}

# Rows are checked against the version they carry, so older runs stay readable.
SCHEMAS = {SCHEMA_VERSION: FIELDS, SCHEMA_V2: {
    **FIELDS, "request": FIELDS["request"] + ("slo_ms",),
    "load": FIELDS["load"] + ("stream", "phase", "destination", "backend_id")}}

INVALID_RUN_CRITERIA = [
    "pod restart in namespace open5gs during run",
    "node CPU > 3000 m on any MEC node",
    "other users' load changed (e.g. vLLM start/stop, node reboot)",
    "guard check FAIL before or after run",
    "deadline_utc passed before run end",
]

PROBE_STATUS =("OK", "HTTP_ERROR", "TIMEOUT", "ERROR")
REQUEST_OUTCOME = ("OK", "HTTP_ERROR", "TIMEOUT", "ERROR", "DNS_FAIL")
DECISION_ACTIONS = ("HOLD", "WOULD_SWITCH", "BLOCKED")


def check(kind, row):
    """Raise ValueError unless row has exactly the schema fields of kind."""
    want, got = set(SCHEMAS.get(row.get("schema_version"), FIELDS)[kind]), set(row)
    if want != got:
        raise ValueError(f"{kind}: missing {sorted(want - got)}, extra {sorted(got - want)}")
    if row["schema_version"] not in SCHEMAS:
        raise ValueError(f"{kind}: schema_version {row['schema_version']} not in {tuple(SCHEMAS)}")
    if kind == "probe" and row["status"] not in PROBE_STATUS:
        raise ValueError(f"probe status {row['status']!r}")
    if kind in ("request", "load") and row["outcome"] not in REQUEST_OUTCOME:
        raise ValueError(f"request outcome {row['outcome']!r}")
    if kind == "decision" and row["action"] not in DECISION_ACTIONS:
        raise ValueError(f"decision action {row['action']!r}")
    return row
