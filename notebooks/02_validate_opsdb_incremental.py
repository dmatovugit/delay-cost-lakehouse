# Databricks notebook source
from pyspark.sql import functions as F

ROOT_PATH = "/Volumes/peachtree_dev/landing/opsdb"

BASELINE_VERSION = 0
FROM_VERSION = 0
TO_VERSION = 1

TABLE_CONFIG = {
    "aircraft": {
        "primary_key": "TailNumber",
        "baseline_rows": 529,
        "incremental_rows": 10,
        "expected_total": 539
    },
    "airports": {
        "primary_key": "AirportCode",
        "baseline_rows": 253,
        "incremental_rows": 7,
        "expected_total": 260
    },
    "flights": {
        "primary_key": "FlightID",
        "baseline_rows": 274747,
        "incremental_rows": 75994,
        "expected_total": 350741
    }
}

print("Configuration loaded successfully")
print(f"Landing path: {ROOT_PATH}")
print(f"Baseline version: {BASELINE_VERSION}")
print(f"Incremental window: {FROM_VERSION} -> {TO_VERSION}")

# COMMAND ----------

baseline_dfs = {}
incremental_dfs = {}

for table_name in TABLE_CONFIG:

    baseline_path = (
        f"{ROOT_PATH}/{table_name}/"
        f"{table_name}_baseline_"
        f"v{BASELINE_VERSION:010d}.parquet"
    )

    incremental_path = (
        f"{ROOT_PATH}/{table_name}/"
        f"{table_name}_changes_"
        f"v{FROM_VERSION:010d}_"
        f"v{TO_VERSION:010d}.parquet"
    )

    print("=" * 70)
    print(f"Table: {table_name}")

    baseline_dfs[table_name] = (
        spark.read.parquet(baseline_path)
    )

    incremental_dfs[table_name] = (
        spark.read.parquet(incremental_path)
    )

    print(f"Baseline: {baseline_path}")
    print(f"Incremental: {incremental_path}")
    print("DataFrames initialized successfully")

print("=" * 70)
print("All six DataFrames initialized")

# COMMAND ----------

schema_results = []

for table_name in TABLE_CONFIG:

    baseline_schema = {
        field.name: field.dataType.simpleString()
        for field in baseline_dfs[table_name].schema.fields
    }

    incremental_schema = {
        field.name: field.dataType.simpleString()
        for field in incremental_dfs[table_name].schema.fields
    }

    missing_columns = sorted(
        set(baseline_schema) - set(incremental_schema)
    )

    extra_columns = sorted(
        set(incremental_schema) - set(baseline_schema)
    )

    type_mismatches = [
        column
        for column in baseline_schema
        if column in incremental_schema
        and baseline_schema[column] != incremental_schema[column]
    ]

    passed = (
        not missing_columns
        and not extra_columns
        and not type_mismatches
    )

    schema_results.append((
        table_name,
        len(baseline_schema),
        len(incremental_schema),
        ", ".join(missing_columns),
        ", ".join(extra_columns),
        ", ".join(type_mismatches),
        "PASS" if passed else "FAIL"
    ))

schema_validation_df = spark.createDataFrame(
    schema_results,
    [
        "TableName",
        "BaselineColumns",
        "IncrementalColumns",
        "MissingColumns",
        "ExtraColumns",
        "TypeMismatches",
        "ValidationStatus"
    ]
)

display(schema_validation_df)

assert all(row[-1] == "PASS" for row in schema_results), (
    "Schema compatibility validation failed"
)

print("ALL SCHEMA VALIDATIONS PASSED")

# COMMAND ----------

count_results = []

for table_name, config in TABLE_CONFIG.items():

    baseline_count = baseline_dfs[table_name].count()

    incremental_count = incremental_dfs[table_name].count()

    combined_count = baseline_count + incremental_count

    difference = combined_count - config["expected_total"]

    passed = (
        baseline_count == config["baseline_rows"]
        and incremental_count == config["incremental_rows"]
        and difference == 0
    )

    count_results.append((
        table_name,
        config["baseline_rows"],
        baseline_count,
        config["incremental_rows"],
        incremental_count,
        config["expected_total"],
        combined_count,
        difference,
        "PASS" if passed else "FAIL"
    ))

count_validation_df = spark.createDataFrame(
    count_results,
    [
        "TableName",
        "ExpectedBaseline",
        "ActualBaseline",
        "ExpectedIncremental",
        "ActualIncremental",
        "ExpectedTotal",
        "ActualTotal",
        "Difference",
        "ValidationStatus"
    ]
)

display(count_validation_df)

assert all(row[-1] == "PASS" for row in count_results), (
    "Row count reconciliation failed"
)

print("ALL ROW COUNT VALIDATIONS PASSED")

# COMMAND ----------

metadata_results = []

for table_name, config in TABLE_CONFIG.items():

    df = incremental_dfs[table_name]

    metrics = df.agg(

        F.count("*").alias("TotalRows"),

        F.min("_change_version").alias("MinVersion"),

        F.max("_change_version").alias("MaxVersion"),

        F.count(
            F.when(
                F.col("_change_operation") == "I", 1
            )
        ).alias("Inserts"),

        F.count(
            F.when(
                F.col("_change_operation") == "U", 1
            )
        ).alias("Updates"),

        F.count(
            F.when(
                F.col("_change_operation") == "D", 1
            )
        ).alias("Deletes"),

        F.count(
            F.when(
                F.col("_change_version").isNull(), 1
            )
        ).alias("NullVersions"),

        F.count(
            F.when(
                F.col("_extract_timestamp").isNull(), 1
            )
        ).alias("NullTimestamps")

    ).first()

    passed = (
        metrics["TotalRows"] == config["incremental_rows"]
        and metrics["MinVersion"] == TO_VERSION
        and metrics["MaxVersion"] == TO_VERSION
        and metrics["Inserts"] == config["incremental_rows"]
        and metrics["Updates"] == 0
        and metrics["Deletes"] == 0
        and metrics["NullVersions"] == 0
        and metrics["NullTimestamps"] == 0
    )

    metadata_results.append((
        table_name,
        metrics["MinVersion"],
        metrics["MaxVersion"],
        metrics["Inserts"],
        metrics["Updates"],
        metrics["Deletes"],
        metrics["NullVersions"],
        metrics["NullTimestamps"],
        "PASS" if passed else "FAIL"
    ))

metadata_validation_df = spark.createDataFrame(
    metadata_results,
    [
        "TableName",
        "MinVersion",
        "MaxVersion",
        "Inserts",
        "Updates",
        "Deletes",
        "NullVersions",
        "NullTimestamps",
        "ValidationStatus"
    ]
)

display(metadata_validation_df)

assert all(row[-1] == "PASS" for row in metadata_results), (
    "Change metadata validation failed"
)

print("ALL CHANGE METADATA VALIDATIONS PASSED")

# COMMAND ----------

combined_dfs = {}
key_results = []

for table_name, config in TABLE_CONFIG.items():

    primary_key = config["primary_key"]

    combined_df = baseline_dfs[table_name].unionByName(
        incremental_dfs[table_name]
    )

    combined_dfs[table_name] = combined_df

    metrics = combined_df.agg(

        F.count("*").alias("TotalRows"),

        F.countDistinct(primary_key).alias("DistinctKeys"),

        F.count(
            F.when(
                F.col(primary_key).isNull(), 1
            )
        ).alias("NullKeys")

    ).first()

    duplicate_keys = (
        metrics["TotalRows"]
        - metrics["NullKeys"]
        - metrics["DistinctKeys"]
    )

    passed = (
        metrics["TotalRows"] == config["expected_total"]
        and metrics["DistinctKeys"] == config["expected_total"]
        and duplicate_keys == 0
        and metrics["NullKeys"] == 0
    )

    key_results.append((
        table_name,
        primary_key,
        metrics["TotalRows"],
        metrics["DistinctKeys"],
        duplicate_keys,
        metrics["NullKeys"],
        "PASS" if passed else "FAIL"
    ))

key_validation_df = spark.createDataFrame(
    key_results,
    [
        "TableName",
        "PrimaryKey",
        "TotalRows",
        "DistinctKeys",
        "DuplicateKeys",
        "NullKeys",
        "ValidationStatus"
    ]
)

display(key_validation_df)

assert all(row[-1] == "PASS" for row in key_results), (
    "Primary key validation failed"
)

print("ALL PRIMARY KEY VALIDATIONS PASSED")

# COMMAND ----------

expected_months = {
    (2026, 1): 66168,
    (2026, 2): 62073,
    (2026, 3): 73391,
    (2026, 4): 73115,
    (2026, 5): 75994
}

monthly_flights_df = (
    combined_dfs["flights"]

    .withColumn(
        "FlightYear",
        F.year("FlightDate")
    )

    .withColumn(
        "FlightMonth",
        F.month("FlightDate")
    )

    .groupBy(
        "FlightYear",
        "FlightMonth"
    )

    .agg(
        F.count("*").alias("RowCount")
    )

    .orderBy(
        "FlightYear",
        "FlightMonth"
    )
)

display(monthly_flights_df)

actual_months = {
    (row["FlightYear"], row["FlightMonth"]): row["RowCount"]
    for row in monthly_flights_df.collect()
}

assert actual_months == expected_months, (
    f"Monthly reconciliation failed: {actual_months}"
)

assert sum(actual_months.values()) == 350741

print("=" * 70)
print("MONTHLY FLIGHT RECONCILIATION PASSED")
print("ALL DATABRICKS INCREMENTAL VALIDATIONS PASSED")
print("=" * 70)