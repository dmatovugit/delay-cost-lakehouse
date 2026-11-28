# Databricks notebook source

VOLUME_ROOT = "/Volumes/peachtree_dev/landing/opsdb"

expected_counts = {
    "aircraft": 529,
    "airports": 253,
    "flights": 274747
}

results = []

for table, expected in expected_counts.items():

    path = (
        f"{VOLUME_ROOT}/{table}/"
        f"{table}_baseline_v0000000000.parquet"
    )

    df = spark.read.parquet(path)

    actual = df.count()

    results.append((
        table,
        expected,
        actual,
        actual - expected,
        "PASS" if actual == expected else "FAIL"
    ))

validation_df = spark.createDataFrame(
    results,
    [
        "TableName",
        "ExpectedRows",
        "ActualRows",
        "Difference",
        "ValidationStatus"
    ]
)

display(validation_df)

assert all(
    row[3] == 0 for row in results
), "Baseline reconciliation failed."