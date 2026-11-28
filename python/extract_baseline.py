
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .opsdb_config import (
    TABLES,
    BASELINE_DIR,
    EXPECTED_BASELINE_COUNTS,
    FETCH_BATCH_SIZE,
    get_connection,
    initialize_directories
)

from .state_manager import (
    load_state,
    save_state,
    mark_sync_success
)

from .upload_databricks import (
    upload_file,
    build_remote_path,
    file_checksum
)


# ==========================================
# BASELINE FILE NAMING
# ==========================================

def baseline_filename(table_name, version):

    return (
        f"{table_name}_baseline_"
        f"v{version:010d}.parquet"
    )


# ==========================================
# SQL SERVER TO ARROW DATA TYPES
# ==========================================

def arrow_schema(description):

    fields = []

    for column in description:

        name = column[0]
        sql_type = column[1]

        type_name = sql_type.__name__

        if type_name == "str":
            arrow_type = pa.string()

        elif type_name == "int":
            arrow_type = pa.int64()

        elif type_name == "bool":
            arrow_type = pa.bool_()

        elif type_name == "float":
            arrow_type = pa.float64()

        elif type_name == "Decimal":
            arrow_type = pa.decimal128(
                column[4],
                column[5]
            )

        elif type_name == "date":
            arrow_type = pa.date32()

        elif type_name == "datetime":
            arrow_type = pa.timestamp("us")

        elif type_name == "bytes":
            arrow_type = pa.binary()

        else:
            raise TypeError(
                f"Unsupported type: "
                f"{name} ({type_name})"
            )

        fields.append(
            pa.field(name, arrow_type)
        )

    fields.extend([
        pa.field("_change_version", pa.int64()),
        pa.field("_change_operation", pa.string()),
        pa.field(
            "_extract_timestamp",
            pa.timestamp("us", tz="UTC")
        )
    ])

    return pa.schema(fields)


# ==========================================
# EXTRACT INDIVIDUAL TABLE
# ==========================================

def extract_table(
    cursor,
    table_name,
    version,
    extract_timestamp
):

    config = TABLES[table_name]

    source_table = config["source"]
    primary_key = config["primary_key"]

    file_name = baseline_filename(
        table_name,
        version
    )

    output_path = BASELINE_DIR / file_name

    temp_path = output_path.with_suffix(
        ".parquet.tmp"
    )

    print(f"\nExtracting {source_table}...")

    cursor.execute(
        f"SELECT * FROM {source_table} "
        f"ORDER BY {primary_key};"
    )

    columns = [
        column[0]
        for column in cursor.description
    ]

    schema = arrow_schema(
        cursor.description
    )

    row_count = 0

    with pq.ParquetWriter(
        temp_path,
        schema,
        compression="snappy"
    ) as writer:

        while True:

            rows = cursor.fetchmany(
                FETCH_BATCH_SIZE
            )

            if not rows:
                break

            records = []

            for row in rows:

                record = dict(
                    zip(columns, row)
                )

                record["_change_version"] = (
                    version
                )

                record["_change_operation"] = "I"

                record["_extract_timestamp"] = (
                    extract_timestamp
                )

                records.append(record)

            arrow_table = pa.Table.from_pylist(
                records,
                schema=schema
            )

            writer.write_table(arrow_table)

            row_count += len(records)

            print(
                f"Extracted: {row_count:,}"
            )

    expected = EXPECTED_BASELINE_COUNTS[
        table_name
    ]

    if row_count != expected:

        raise RuntimeError(
            f"{table_name}: expected "
            f"{expected:,}, extracted "
            f"{row_count:,}"
        )

    parquet_rows = pq.ParquetFile(
        temp_path
    ).metadata.num_rows

    if parquet_rows != row_count:

        raise RuntimeError(
            "Parquet row count mismatch."
        )

    temp_path.replace(output_path)

    print(f"Completed: {file_name}")
    print(f"Rows: {row_count:,}")

    return {
        "table": table_name,
        "local_path": str(output_path),
        "remote_path": build_remote_path(
            table_name,
            file_name
        ),
        "row_count": row_count,
        "sha256": file_checksum(output_path)
    }



# ==========================================
# CREATE CONSISTENT BASELINE SNAPSHOT
# ==========================================

def create_baseline():

    connection = get_connection()

    try:

        # Establish isolation level before
        # starting the extraction transaction.

        connection.autocommit = True

        cursor = connection.cursor()

        cursor.execute(
            "SET TRANSACTION ISOLATION LEVEL SNAPSHOT;"
        )

        # Enable manual transaction management.

        connection.autocommit = False

        cursor = connection.cursor()

        # Capture the synchronization watermark.

        cursor.execute("""
            SELECT
                CHANGE_TRACKING_CURRENT_VERSION();
        """)

        version = cursor.fetchone()[0]

        if version is None:

            raise RuntimeError(
                "Change Tracking is not enabled."
            )

        if version != 0:

            raise RuntimeError(
                f"Expected initial version 0, "
                f"found {version}. "
                "Review source changes first."
            )

        print(
            f"Baseline Change Tracking "
            f"version: {version}"
        )

        extract_timestamp = datetime.now(
            timezone.utc
        )

        files = []

        for table_name in TABLES:

            result = extract_table(
                cursor,
                table_name,
                version,
                extract_timestamp
            )

            files.append(result)

        connection.commit()

        return {
            "batch_type": "baseline",
            "version": version,
            "files": files
        }

    except Exception:

        if not connection.autocommit:
            connection.rollback()

        raise

    finally:

        connection.close()



# ==========================================
# VERIFY AND UPLOAD PENDING BATCH
# ==========================================

def upload_baseline(batch):

    if batch["batch_type"] != "baseline":

        raise RuntimeError(
            "Unexpected pending batch type."
        )

    # Verify all local files before uploading.

    for item in batch["files"]:

        local_path = Path(
            item["local_path"]
        )

        if not local_path.is_file():

            raise FileNotFoundError(
                local_path
            )

        if file_checksum(local_path) != item["sha256"]:

            raise RuntimeError(
                f"Local checksum mismatch: "
                f"{local_path}"
            )

    for item in batch["files"]:

        print(
            f"\nUploading {item['table']}..."
        )

        upload_file(
            item["local_path"],
            item["remote_path"]
        )


# ==========================================
# MAIN EXECUTION
# ==========================================

def main():

    initialize_directories()

    state = load_state()

    if state["baseline_completed"]:

        print("Baseline already completed.")

        print(
            f"Last synchronized version: "
            f"{state['last_sync_version']}"
        )

        return

    pending_batch = state["pending_batch"]

    if pending_batch is None:

        print("=" * 50)
        print("OPSDB BASELINE EXTRACTION")
        print("=" * 50)

        pending_batch = create_baseline()

        state["pending_batch"] = pending_batch

        save_state(state)

        print("\nPending batch saved.")

    else:

        print(
            "Resuming existing pending batch."
        )

    upload_baseline(pending_batch)

    version = pending_batch["version"]

    mark_sync_success(version)

    print("\n" + "=" * 50)
    print("BASELINE EXTRACTION SUMMARY")
    print("=" * 50)

    total_rows = 0

    for item in pending_batch["files"]:

        print(
            f"{item['table']:15}"
            f"{item['row_count']:>12,}"
        )

        total_rows += item["row_count"]

    print("-" * 50)
    print(f"Total rows: {total_rows:,}")
    print(f"Last sync version: {version}")
    print("Baseline completed successfully.")


if __name__ == "__main__":

    main()
