
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .opsdb_config import (
    TABLES,
    CHANGES_DIR,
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

from .extract_baseline import arrow_schema


# ==========================================
# INCREMENTAL FILE NAMING
# ==========================================

def changes_filename(table_name, from_version, to_version):

    return (
        f"{table_name}_changes_"
        f"v{from_version:010d}_"
        f"v{to_version:010d}.parquet"
    )


# ==========================================
# SQL IDENTIFIER QUOTING
# ==========================================

def quote_identifier(name):

    return "[" + name.replace("]", "]]") + "]"


# ==========================================
# VALIDATE CHANGE TRACKING WATERMARK
# ==========================================

def validate_watermark(cursor, last_version):

    cursor.execute("""
        SELECT CHANGE_TRACKING_CURRENT_VERSION();
    """)

    current_version = cursor.fetchone()[0]

    if current_version is None:

        raise RuntimeError(
            "Database Change Tracking is not enabled."
        )

    if last_version > current_version:

        raise RuntimeError(
            "Stored watermark exceeds current SQL version. "
            "Possible database restore or source reset."
        )

    for table_name, config in TABLES.items():

        cursor.execute("""
            SELECT CHANGE_TRACKING_MIN_VALID_VERSION(
                OBJECT_ID(?)
            );
        """, config["source"])

        minimum_version = cursor.fetchone()[0]

        if minimum_version is None:

            raise RuntimeError(
                f"Change Tracking unavailable: {table_name}"
            )

        if last_version < minimum_version:

            raise RuntimeError(
                f"Expired watermark for {table_name}. "
                f"Stored version: {last_version}. "
                f"Minimum valid version: {minimum_version}. "
                "Rebaseline required."
            )

        print(
            f"{table_name}: "
            f"minimum valid version = {minimum_version}"
        )

    return current_version


# ==========================================
# BUILD INCREMENTAL SQL QUERY
# ==========================================

def build_change_query(source_table, primary_key, columns):

    projections = []

    for column in columns:

        quoted = quote_identifier(column)

        if column == primary_key:

            projections.append(
                f"CT.{quoted} AS {quoted}"
            )

        else:

            projections.append(
                f"S.{quoted} AS {quoted}"
            )

    projections.extend([
        "CT.SYS_CHANGE_VERSION AS [_change_version]",
        "CT.SYS_CHANGE_OPERATION AS [_change_operation]"
    ])

    select_list = ",\n            ".join(projections)

    key = quote_identifier(primary_key)

    source = ".".join(
        quote_identifier(part)
        for part in source_table.split(".")
    )

    return f"""
        SELECT
            {select_list}
        FROM CHANGETABLE(
            CHANGES {source}, ?
        ) AS CT
        LEFT JOIN {source} AS S
            ON CT.{key} = S.{key}
        WHERE CT.SYS_CHANGE_VERSION <= ?
        ORDER BY
            CT.SYS_CHANGE_VERSION,
            CT.{key};
    """


# ==========================================
# EXTRACT INDIVIDUAL TABLE CHANGES
# ==========================================

def extract_table_changes(
    cursor,
    table_name,
    from_version,
    to_version,
    extract_timestamp
):

    config = TABLES[table_name]

    source_table = config["source"]

    primary_key = config["primary_key"]

    print(f"\nExtracting changes: {source_table}")

    # Retrieve source metadata without reading rows.

    cursor.execute(
        f"SELECT TOP (0) * FROM {source_table};"
    )

    columns = [
        column[0]
        for column in cursor.description
    ]

    schema = arrow_schema(cursor.description)

    query = build_change_query(
        source_table,
        primary_key,
        columns
    )

    cursor.execute(
        query,
        from_version,
        to_version
    )

    result_columns = [
        column[0]
        for column in cursor.description
    ]

    file_name = changes_filename(
        table_name,
        from_version,
        to_version
    )

    output_path = CHANGES_DIR / file_name

    temp_path = output_path.with_suffix(
        ".parquet.tmp"
    )

    row_count = 0

    operation_counts = {
        "I": 0,
        "U": 0,
        "D": 0
    }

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
                    zip(result_columns, row)
                )

                record["_extract_timestamp"] = (
                    extract_timestamp
                )

                operation = record[
                    "_change_operation"
                ]

                if operation not in operation_counts:

                    raise RuntimeError(
                        f"Unknown operation: {operation}"
                    )

                operation_counts[operation] += 1

                records.append(record)

            arrow_table = pa.Table.from_pylist(
                records,
                schema=schema
            )

            writer.write_table(arrow_table)

            row_count += len(records)

            print(
                f"Extracted changes: {row_count:,}"
            )

    # Do not upload empty Parquet files.

    if row_count == 0:

        temp_path.unlink(missing_ok=True)

        print("No changes detected.")

        return None

    parquet_rows = pq.ParquetFile(
        temp_path
    ).metadata.num_rows

    if parquet_rows != row_count:

        raise RuntimeError(
            "Parquet row count mismatch."
        )

    temp_path.replace(output_path)

    print(f"Completed: {file_name}")
    print(f"Inserted: {operation_counts['I']:,}")
    print(f"Updated:  {operation_counts['U']:,}")
    print(f"Deleted:  {operation_counts['D']:,}")

    return {
        "table": table_name,
        "local_path": str(output_path),
        "remote_path": build_remote_path(
            table_name,
            file_name
        ),
        "row_count": row_count,
        "operations": operation_counts,
        "sha256": file_checksum(output_path)
    }


# ==========================================
# CREATE CONSISTENT INCREMENTAL SNAPSHOT
# ==========================================

def create_changes_batch(last_version):

    connection = get_connection()

    try:

        # Establish snapshot isolation before
        # starting the extraction transaction.

        connection.autocommit = True

        cursor = connection.cursor()

        cursor.execute("""
            SET TRANSACTION ISOLATION LEVEL SNAPSHOT;
        """)

        connection.autocommit = False

        cursor = connection.cursor()

        current_version = validate_watermark(
            cursor,
            last_version
        )

        print(
            f"Last sync version: {last_version}"
        )

        print(
            f"Current SQL version: {current_version}"
        )

        if current_version == last_version:

            connection.commit()

            return None

        extract_timestamp = datetime.now(
            timezone.utc
        )

        files = []

        for table_name in TABLES:

            result = extract_table_changes(
                cursor,
                table_name,
                last_version,
                current_version,
                extract_timestamp
            )

            if result is not None:

                files.append(result)

        connection.commit()

        return {
            "batch_type": "changes",
            "from_version": last_version,
            "version": current_version,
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

def upload_changes(batch):

    if batch["batch_type"] != "changes":

        raise RuntimeError(
            "Unexpected pending batch type."
        )

    # Validate all local files before uploading.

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
                f"Local checksum mismatch: {local_path}"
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
# DISPLAY EXTRACTION SUMMARY
# ==========================================

def print_summary(batch):

    print("\n" + "=" * 55)
    print("INCREMENTAL EXTRACTION SUMMARY")
    print("=" * 55)

    print(
        f"From version: {batch['from_version']}"
    )

    print(
        f"To version:   {batch['version']}"
    )

    totals = {
        "I": 0,
        "U": 0,
        "D": 0
    }

    total_rows = 0

    for item in batch["files"]:

        print(
            f"{item['table']:15}"
            f"{item['row_count']:>12,}"
        )

        total_rows += item["row_count"]

        for operation in totals:

            totals[operation] += (
                item["operations"][operation]
            )

    print("-" * 55)

    print(f"Total changes: {total_rows:,}")
    print(f"Inserted:      {totals['I']:,}")
    print(f"Updated:       {totals['U']:,}")
    print(f"Deleted:       {totals['D']:,}")

    print(
        f"Last sync version: {batch['version']}"
    )

    print("Incremental extraction completed.")


# ==========================================
# MAIN EXECUTION
# ==========================================

def main():

    initialize_directories()

    state = load_state()

    if not state["baseline_completed"]:

        raise RuntimeError(
            "Baseline extraction must complete first."
        )

    last_version = state["last_sync_version"]

    pending_batch = state["pending_batch"]

    print("=" * 55)
    print("OPSDB INCREMENTAL EXTRACTION")
    print("=" * 55)

    if pending_batch is None:

        pending_batch = create_changes_batch(
            last_version
        )

        if pending_batch is None:

            print("No source changes detected.")

            print(
                f"Watermark remains: {last_version}"
            )

            return

        state["pending_batch"] = pending_batch

        save_state(state)

        print("\nPending batch saved.")

    else:

        print(
            "Resuming existing pending batch."
        )

    if pending_batch["batch_type"] != "changes":

        raise RuntimeError(
            "Unexpected pending batch type."
        )

    if pending_batch["from_version"] != last_version:

        raise RuntimeError(
            "Pending batch watermark mismatch."
        )

    if pending_batch["version"] <= last_version:

        raise RuntimeError(
            "Invalid pending batch target version."
        )

    upload_changes(pending_batch)

    mark_sync_success(
        pending_batch["version"]
    )

    print_summary(pending_batch)


if __name__ == "__main__":

    main()
