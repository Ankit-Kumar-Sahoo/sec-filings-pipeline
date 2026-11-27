"""Download companyfacts and submissions JSON for a batch of companies into S3.

Event: {"start": 0, "count": 100}   (rows of config/companies.csv)
   or: {"ciks": ["0000320193"]}     (specific companies, for testing)
Writes:
  raw/api/companyfacts/CIK##########.json
  raw/api/submissions/CIK##########.json
  logs/ingest_edgar_api/<timestamp>_start<N>.json   (run summary)
"""
import csv
import io
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["S3_BUCKET"]
USER_AGENT = os.environ["SEC_USER_AGENT"]
DELAY = float(os.environ.get("REQUEST_DELAY_SECONDS", "0.15"))  # about 6 requests/second
ENDPOINTS = {
    "companyfacts": "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json",
    "submissions": "https://data.sec.gov/submissions/CIK{cik}.json",
}


def load_ciks():
    body = s3.get_object(Bucket=BUCKET, Key="config/companies.csv")["Body"].read().decode("utf-8")
    return [row["cik"].zfill(10) for row in csv.DictReader(io.StringIO(body))]


def fetch(url, attempts=3):
    """Return the response body, or None if the SEC has no file (404)."""
    for attempt in range(1, attempts + 1):
        time.sleep(DELAY)  # stay under the SEC limit of 10 requests per second
        try:
            request = urllib.request.Request(
                url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"}
            )
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            error = e
            if e.code in (403, 429):  # rate limited: back off longer
                time.sleep(10 * attempt)
        except Exception as e:
            error = e
        time.sleep(2 * attempt)
    raise error


def lambda_handler(event, context):
    start = int(event.get("start", 0))
    if event.get("ciks"):
        ciks = [c.zfill(10) for c in event["ciks"]]
    else:
        ciks = load_ciks()[start : start + int(event.get("count", 100))]

    written, total_bytes, skipped, failed = 0, 0, [], []
    for cik in ciks:
        for name, template in ENDPOINTS.items():
            try:
                data = fetch(template.format(cik=cik))
            except Exception as e:
                failed.append({"cik": cik, "endpoint": name, "error": str(e)})
                continue
            if data is None:
                skipped.append({"cik": cik, "endpoint": name})
                continue
            s3.put_object(
                Bucket=BUCKET, Key=f"raw/api/{name}/CIK{cik}.json",
                Body=data, ContentType="application/json",
            )
            written += 1
            total_bytes += len(data)

    summary = {
        "start": start, "companies": len(ciks), "files_written": written,
        "bytes_written": total_bytes, "skipped": skipped, "failed": failed,
    }
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    s3.put_object(
        Bucket=BUCKET, Key=f"logs/ingest_edgar_api/{stamp}_start{start}.json",
        Body=json.dumps(summary, indent=2), ContentType="application/json",
    )
    print(json.dumps({k: (len(v) if isinstance(v, list) else v) for k, v in summary.items()}))
    return summary