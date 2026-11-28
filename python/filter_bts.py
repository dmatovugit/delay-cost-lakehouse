from pathlib import Path
from contextlib import contextmanager
from zipfile import ZipFile
import re
import pandas as pd


# ==========================================
# CONFIGURATION
# ==========================================

ROOT = Path.home() / "Gambill_Proj1_PeachtreeAir"

RAW_DIR = ROOT / "data" / "raw" / "bts"
OUTPUT_DIR = ROOT / "data" / "filtered" / "bts"

CARRIER = "OO"
YEAR = 2026
MONTHS = [1, 2, 3, 4, 5, 6]

CHUNK_SIZE = 100_000

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ==========================================
# REQUIRED BTS COLUMNS
# ==========================================

REQUIRED_COLUMNS = [
    "FlightDate",
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Tail_Number",
    "Origin",
    "OriginCityName",
    "OriginState",
    "Dest",
    "DestCityName",
    "DestState",
    "CRSDepTime",
    "DepTime",
    "CRSArrTime",
    "ArrTime",
    "DepDelay",
    "ArrDelay",
    "Cancelled",
    "Diverted",
    "CarrierDelay",
    "WeatherDelay",
    "NASDelay",
    "SecurityDelay",
    "LateAircraftDelay"
]


# ==========================================
# DISCOVER SOURCE FILES
# ==========================================

def find_source_file(year, month):

    pattern = re.compile(
        rf"_{year}_0?{month}\.(csv|zip)$",
        re.IGNORECASE
    )

    matches = [
        path
        for path in ROOT.rglob("*")
        if path.is_file()
        and path.name.startswith(
            "On_Time_Reporting_Carrier"
        )
        and pattern.search(path.name)
    ]

    if not matches:
        raise FileNotFoundError(
            f"No BTS source found for {year}-{month:02d}"
        )

    # Prefer compressed source files
    matches.sort(
        key=lambda p: (
            p.suffix.lower() != ".zip",
            str(p)
        )
    )

    return matches[0]


# ==========================================
# OPEN ZIP OR CSV
# ==========================================

@contextmanager
def open_source(source_file):

    if source_file.suffix.lower() == ".zip":

        with ZipFile(source_file) as archive:

            csv_files = [
                name for name in archive.namelist()
                if name.lower().endswith(".csv")
            ]

            if len(csv_files) != 1:
                raise ValueError(
                    f"Expected one CSV in {source_file.name}"
                )

            with archive.open(csv_files[0]) as source:
                yield source

    else:

        with source_file.open("rb") as source:
            yield source


# ==========================================
# FILTER ONE MONTH
# ==========================================

def filter_month(year, month):

    source_file = find_source_file(year, month)

    output_file = (
        OUTPUT_DIR /
        f"{CARRIER}_{year}_{month:02d}.csv"
    )

    temp_file = output_file.with_suffix(".csv.part")

    total_rows = 0
    filtered_rows = 0
    first_chunk = True

    print("\n" + "=" * 60)
    print(f"Processing: {year}-{month:02d}")
    print(f"Source: {source_file.name}")
    print("=" * 60)

    try:

        with open_source(source_file) as source:

            reader = pd.read_csv(
                source,
                usecols=REQUIRED_COLUMNS,
                dtype=str,
                chunksize=CHUNK_SIZE
            )

            for chunk in reader:

                total_rows += len(chunk)

                filtered = chunk.loc[
                    chunk["Reporting_Airline"] == CARRIER,
                    REQUIRED_COLUMNS
                ]

                filtered_rows += len(filtered)

                filtered.to_csv(
                    temp_file,
                    mode="w" if first_chunk else "a",
                    header=first_chunk,
                    index=False
                )

                first_chunk = False

                print(
                    f"Scanned: {total_rows:,} | "
                    f"SkyWest: {filtered_rows:,}"
                )

        if filtered_rows == 0:
            raise ValueError(
                f"No {CARRIER} records found "
                f"for {year}-{month:02d}"
            )

        temp_file.replace(output_file)

    except Exception:

        temp_file.unlink(missing_ok=True)
        raise

    print(f"Completed: {output_file.name}")
    print(f"Total source rows: {total_rows:,}")
    print(f"SkyWest rows: {filtered_rows:,}")

    return {
        "Year": year,
        "Month": month,
        "Carrier": CARRIER,
        "SourceFile": source_file.name,
        "SourceRows": total_rows,
        "FilteredRows": filtered_rows,
        "OutputFile": output_file.name
    }


# ==========================================
# MAIN EXECUTION
# ==========================================

def main():

    results = []

    for month in MONTHS:

        result = filter_month(YEAR, month)
        results.append(result)

    summary = pd.DataFrame(results)

    summary_file = (
        OUTPUT_DIR / "filter_summary.csv"
    )

    summary.to_csv(summary_file, index=False)

    print("\n" + "=" * 60)
    print("BTS FILTERING SUMMARY")
    print("=" * 60)

    print(
        summary[
            ["Year", "Month", "SourceRows", "FilteredRows"]
        ].to_string(index=False)
    )

    print(
        f"\nTotal source rows: "
        f"{summary['SourceRows'].sum():,}"
    )

    print(
        f"Total SkyWest rows: "
        f"{summary['FilteredRows'].sum():,}"
    )

    print(f"\nSummary saved to: {summary_file}")


if __name__ == "__main__":
    main()