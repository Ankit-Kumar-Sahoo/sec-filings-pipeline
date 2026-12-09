"""
Export the mart tables from Athena to local CSV files for Tableau.

For each table in sec_marts, the script runs SELECT * in Athena, waits for the
query to finish, and downloads the CSV result that Athena writes to S3.

Usage (from the project root, with fresh Learner Lab credentials):
    conda activate sec-pipeline
    python dashboard/export_marts.py

Output: dashboard/data/<table>.csv
"""
import os
import sys
import time
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUTPUT_DIR = PROJECT_ROOT / "dashboard" / "data"

TABLES = [
    "dim_company",
    "dim_date",
    "dim_form_type",
    "dim_line_item",
    "dim_period",
    "fact_filing",
    "fact_financials",
]


def load_env(path: Path) -> dict:
    """Read KEY=VALUE lines from the project's .env file."""
    values = {}
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip().strip('"').strip("'")
    return values


ENV = load_env(PROJECT_ROOT / ".env")
REGION = ENV.get("AWS_REGION", "us-east-1")
PROFILE = ENV.get("AWS_PROFILE", "default")
BUCKET = ENV.get("S3_BUCKET", "sec-filings-pipeline-g03-ankit")
WORKGROUP = ENV.get("ATHENA_WORKGROUP", "primary")
DATABASE = ENV.get("DBT_SCHEMA", "sec_marts")
RESULTS = f"s3://{BUCKET}/athena-results/exports/"

session = boto3.Session(profile_name=PROFILE, region_name=REGION)
athena = session.client("athena")
s3 = session.client("s3")


def start_query(table: str) -> str:
    response = athena.start_query_execution(
        QueryString=f"SELECT * FROM {DATABASE}.{table}",
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": RESULTS},
        WorkGroup=WORKGROUP,
    )
    return response["QueryExecutionId"]


def wait_for(query_id: str) -> dict:
    while True:
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            return execution
        time.sleep(1)


def download(execution: dict, table: str) -> Path:
    location = execution["ResultConfiguration"]["OutputLocation"]  # s3://bucket/key.csv
    bucket, key = location.replace("s3://", "", 1).split("/", 1)
    target = OUTPUT_DIR / f"{table}.csv"
    s3.download_file(bucket, key, str(target))
    return target


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Exporting {len(TABLES)} tables from {DATABASE} to {OUTPUT_DIR}\n")

    try:
        # Start all queries first so they run in parallel, then collect the results.
        query_ids = {table: start_query(table) for table in TABLES}
    except ClientError as error:
        if "ExpiredToken" in str(error) or "security token" in str(error).lower():
            sys.exit("AWS credentials have expired. Refresh ~/.aws/credentials from Learner Lab and run again.")
        raise

    total_scanned = 0
    failed = []
    for table, query_id in query_ids.items():
        execution = wait_for(query_id)
        state = execution["Status"]["State"]
        if state != "SUCCEEDED":
            reason = execution["Status"].get("StateChangeReason", "unknown reason")
            failed.append(table)
            print(f"  {table:<17} FAILED: {reason}")
            continue

        target = download(execution, table)
        with target.open(encoding="utf-8") as f:
            rows = sum(1 for _ in f) - 1  # minus the header line
        scanned = execution["Statistics"].get("DataScannedInBytes", 0)
        total_scanned += scanned
        print(f"  {table:<17} {rows:>9,} rows   {target.stat().st_size / 1e6:6.2f} MB")

    print(f"\nData scanned by Athena: {total_scanned / 1e6:.2f} MB")
    if failed:
        sys.exit(f"Failed tables: {', '.join(failed)}")
    print("Done. In Tableau, use Data > Refresh All Extracts (or reopen the workbook) to load the new files.")


if __name__ == "__main__":
    main()
