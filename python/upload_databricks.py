from pathlib import Path
from tempfile import TemporaryDirectory

import hashlib
import subprocess
import time

from .opsdb_config import (
    DATABRICKS_PROFILE,
    VOLUME_ROOT,
    UPLOAD_MAX_RETRIES,
    UPLOAD_RETRY_DELAY_SECONDS
)


# ==========================================
# CUSTOM EXCEPTION
# ==========================================

class UploadError(RuntimeError):
    pass


# ==========================================
# EXECUTE DATABRICKS CLI
# ==========================================

def run_databricks(*args):

    command = [
        "databricks",
        *args,
        "--profile",
        DATABRICKS_PROFILE
    ]

    return subprocess.run(
        command,
        capture_output=True,
        text=True,
        check=False,
        timeout=300
    )


# ==========================================
# CALCULATE FILE CHECKSUM
# ==========================================

def file_checksum(file_path):

    digest = hashlib.sha256()

    with Path(file_path).open("rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):

            digest.update(chunk)

    return digest.hexdigest()


# ==========================================
# VERIFY REMOTE FILE CONTENT
# ==========================================

def verify_remote_file(local_path, remote_path):

    with TemporaryDirectory() as temp_dir:

        downloaded_file = (
            Path(temp_dir) / Path(local_path).name
        )

        result = run_databricks(
            "fs",
            "cp",
            remote_path,
            str(downloaded_file)
        )

        if result.returncode != 0:
            return False

        if not downloaded_file.exists():
            return False

        return (
            file_checksum(local_path)
            == file_checksum(downloaded_file)
        )


# ==========================================
# BUILD REMOTE FILE PATH
# ==========================================

def build_remote_path(table_name, file_name):

    if table_name not in {
        "aircraft",
        "airports",
        "flights"
    }:

        raise ValueError(
            f"Unsupported table: {table_name}"
        )

    if (
        not file_name
        or "/" in file_name
        or "\\" in file_name
        or file_name in {".", ".."}
    ):

        raise ValueError("Invalid file name.")

    return (
        f"{VOLUME_ROOT}/"
        f"{table_name}/"
        f"{file_name}"
    )


# ==========================================
# UPLOAD WITH RETRY AND VERIFICATION
# ==========================================

def upload_file(local_path, remote_path):

    local_path = Path(local_path)

    if not local_path.is_file():

        raise FileNotFoundError(local_path)

    last_error = None

    for attempt in range(
        1,
        UPLOAD_MAX_RETRIES + 1
    ):

        print(
            f"Upload attempt "
            f"{attempt}/{UPLOAD_MAX_RETRIES}"
        )

        try:

            # Do not overwrite existing files.

            result = run_databricks(
                "fs",
                "cp",
                str(local_path),
                remote_path
            )

            # Verify even if upload returned an error.
            # A previous attempt may have succeeded.

            if verify_remote_file(
                local_path,
                remote_path
            ):

                print("Upload verified.")
                print(remote_path)

                return remote_path

            last_error = (
                result.stderr
                or result.stdout
                or "Remote verification failed."
            )

        except (
            subprocess.TimeoutExpired,
            OSError
        ) as error:

            last_error = str(error)

        if attempt < UPLOAD_MAX_RETRIES:

            delay = (
                UPLOAD_RETRY_DELAY_SECONDS
                * (2 ** (attempt - 1))
            )

            print(f"Retrying in {delay} seconds...")

            time.sleep(delay)

    raise UploadError(
        f"Upload could not be verified: "
        f"{remote_path}\n"
        f"Last error: {last_error}"
    )