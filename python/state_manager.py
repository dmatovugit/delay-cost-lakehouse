from pathlib import Path
from datetime import datetime, timezone
import json
import os

from .opsdb_config import STATE_FILE


# ==========================================
# INITIAL STATE
# ==========================================

def default_state():

    return {
        "schema_version": 1,
        "baseline_completed": False,
        "last_sync_version": None,
        "last_successful_sync_utc": None,
        "pending_batch": None
    }


# ==========================================
# READ STATE
# ==========================================

def load_state(path=STATE_FILE):

    path = Path(path)

    if not path.exists():

        return default_state()

    with path.open(
        "r",
        encoding="utf-8"
    ) as file:

        state = json.load(file)

    if state.get("schema_version") != 1:

        raise ValueError(
            "Unsupported state schema version."
        )

    version = state.get("last_sync_version")

    if state.get("baseline_completed"):

        if type(version) is not int or version < 0:

            raise ValueError(
                "Invalid synchronization version."
            )

    elif version is not None:

        raise ValueError(
            "Watermark exists without completed baseline."
        )

    return state


# ==========================================
# ATOMIC STATE PERSISTENCE
# ==========================================

def save_state(state, path=STATE_FILE):

    path = Path(path)

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_path = path.with_suffix(".json.tmp")

    with temp_path.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            state,
            file,
            indent=4
        )

        file.flush()

        os.fsync(file.fileno())

    os.replace(
        temp_path,
        path
    )


# ==========================================
# RECORD SUCCESSFUL SYNCHRONIZATION
# ==========================================

def mark_sync_success(
    version,
    path=STATE_FILE
):

    if type(version) is not int or version < 0:

        raise ValueError(
            "Version must be a non-negative integer."
        )

    state = load_state(path)

    previous_version = state["last_sync_version"]

    if (
        previous_version is not None
        and version < previous_version
    ):

        raise ValueError(
            "Synchronization version cannot move backward."
        )

    state["baseline_completed"] = True

    state["last_sync_version"] = version

    state["last_successful_sync_utc"] = (
        datetime.now(timezone.utc).isoformat()
    )

    state["pending_batch"] = None

    save_state(
        state,
        path
    )

    return state


# ==========================================
# GET LAST SUCCESSFUL VERSION
# ==========================================

def get_last_sync_version(path=STATE_FILE):

    state = load_state(path)

    return state["last_sync_version"]

# ==========================================
# VALIDATE INCREMENTAL LOADING READINESS
# ==========================================

def validate_incremental_load(
    current_version,
    path=STATE_FILE
):

    state = load_state(path)

    if state["baseline_completed"] is not True:

        raise RuntimeError(
            "Incremental loading is locked until "
            "the baseline extraction is completed."
        )

    last_sync_version = state["last_sync_version"]

    if (
        type(last_sync_version) is not int
        or last_sync_version < 0
    ):

        raise RuntimeError(
            "Invalid synchronization watermark."
        )

    if (
        type(current_version) is not int
        or current_version < 0
    ):

        raise RuntimeError(
            "Invalid SQL Server Change Tracking version."
        )

    if last_sync_version > current_version:

        raise RuntimeError(
            "Synchronization watermark is ahead "
            "of the SQL Server Change Tracking version."
        )

    if state["pending_batch"] is not None:

        raise RuntimeError(
            "A pending extraction batch exists. "
            "Complete extraction recovery before "
            "loading additional source data."
        )

    return state