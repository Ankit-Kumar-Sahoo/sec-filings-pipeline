"""Download one quarterly SEC Financial Statement Data Sets ZIP and land it in S3.

Event: {"year": 2025, "quarter": 1}
Writes:
  raw/fsds/zip/year=YYYY/quarter=Q/YYYYqQ.zip        (original file)
  raw/fsds/<table>/year=YYYY/quarter=Q/<table>.txt   (sub, num, tag, pre)
"""
import json
import os
import time
import urllib.error
import urllib.request
import zipfile

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["S3_BUCKET"]
USER_AGENT = os.environ["SEC_USER_AGENT"]
BASE_URL = os.environ.get(
    "FSDS_BASE_URL", "https://www.sec.gov/files/dera/data/financial-statement-data-sets"
)
TABLES = ("sub", "num", "tag", "pre")


def download(url, path, attempts=3):
    """Stream a file to /tmp, retrying on network errors. Returns its size in bytes."""
    for attempt in range(1, attempts + 1):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(request, timeout=120) as response, open(path, "wb") as f:
                while chunk := response.read(1024 * 1024):
                    f.write(chunk)
            return os.path.getsize(path)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise  # quarter not published: no point retrying
            error = e
        except Exception as e:
            error = e
        print(f"Attempt {attempt} failed for {url}: {error}")
        time.sleep(5 * attempt)
    raise error


def lambda_handler(event, context):
    year, quarter = int(event["year"]), int(event["quarter"])
    name = f"{year}q{quarter}"
    partition = f"year={year}/quarter={quarter}"
    local_zip = f"/tmp/{name}.zip"

    zip_bytes = download(f"{BASE_URL}/{name}.zip", local_zip)
    s3.upload_file(local_zip, BUCKET, f"raw/fsds/zip/{partition}/{name}.zip")

    extracted = {}
    with zipfile.ZipFile(local_zip) as archive:
        for table in TABLES:
            member = f"{table}.txt"
            with archive.open(member) as source:  # streamed, never fully in memory
                s3.upload_fileobj(source, BUCKET, f"raw/fsds/{table}/{partition}/{member}")
            extracted[table] = archive.getinfo(member).file_size
    os.remove(local_zip)

    result = {"quarter": name, "zip_bytes": zip_bytes, "extracted_bytes": extracted}
    print(json.dumps(result))
    return result