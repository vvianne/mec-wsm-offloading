import json
import os
import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone


SESSION_ID = uuid.uuid4().hex


def append_event(event_type, **details):
    """
    Append one structured event into JSONL.
    Logging failures must not stop the controller.
    """

    log_path = os.getenv(
        "EXPERIMENT_LOG_PATH", ""
    ).strip()

    if not log_path:
        return False

    event = {
        **details,
        "schema_version": 1,
        "event_id": uuid.uuid4().hex,
        "session_id": SESSION_ID,
        "timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat(timespec="milliseconds"),
        "run_id": os.getenv("EXPERIMENT_RUN_ID"),
        "scenario_id": os.getenv("EXPERIMENT_SCENARIO_ID"),
        "method": os.getenv(
            "EXPERIMENT_METHOD",
            "EXTENDED_DIJKSTRA"
        ),
        "event_type": event_type,
    }

    try:
        target = Path(log_path)
        target.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        serialized = json.dumps(
            event,
            ensure_ascii=False,
            allow_nan=False
        )

        with target.open(
            "a", encoding="utf-8"
        ) as file:
            file.write(serialized + "\n")

        return True

    except (OSError, TypeError, ValueError) as error:
        print(
            f"[ExperimentLogger] "
            f"{type(error).__name__}: {error}",
            file=sys.stderr,
            flush=True
        )
        return False
