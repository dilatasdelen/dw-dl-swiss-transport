"""Collect newly published Ist-Daten v2 CSVs into S3 Bronze."""

import hashlib
import json
import re
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

import boto3
from awsglue.utils import getResolvedOptions
from botocore.exceptions import ClientError

CATALOG_API = (
    "https://api.opentransportdata.swiss/ckan-api/"
    "package_show?id=ist-daten-v2"
)
SECRET_ID = "swiss-transit/ckan-api"
PREFIX = "bronze/ist_daten/version=v2"
LOOKBACK_DAYS = 14
CHUNK_SIZE = 8 * 1024 * 1024
CSV_DATE = re.compile(r"^(\d{4}-\d{2}-\d{2}).*\.csv$", re.IGNORECASE)


def open_source(url, token=None):
    headers = {"User-Agent": "ist-daten-bronze-ingest"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return urlopen(Request(url, headers=headers), timeout=120)


def completed(s3, bucket, day):
    """Check that the success manifest points to a CSV of the recorded size."""
    folder = f"{PREFIX}/service_date={day}"
    uri_prefix = f"s3://{bucket}/"

    try:
        result = s3.get_object(Bucket=bucket, Key=f"{folder}/ingestion.json")
        with result["Body"] as body:
            record = json.load(body)

        uri = record.get("s3_uri", "")
        if record.get("status") != "success" or not uri.startswith(f"{uri_prefix}{folder}/"):
            return False

        obj = s3.head_object(Bucket=bucket, Key=uri[len(uri_prefix):])
        return obj["ContentLength"] > 0 and obj["ContentLength"] == record.get("size_bytes")
    except ClientError as error:
        # A missing object needs ingestion. Permission and service errors fail the run.
        if error.response["Error"]["Code"] in {"NoSuchKey", "404", "NotFound"}:
            return False
        raise


def save_csv(s3, bucket, day, url):
    """Copy the source bytes and write the success manifest after upload."""
    folder = f"{PREFIX}/service_date={day}"
    key = f"{folder}/IstDaten.csv"
    digest = hashlib.sha256()

    # Daily CSVs can be large. Use temporary disk space to keep memory use bounded.
    with tempfile.TemporaryFile() as temp:
        with open_source(url) as source:
            expected_size = source.headers.get("Content-Length")
            while chunk := source.read(CHUNK_SIZE):
                temp.write(chunk)
                digest.update(chunk)

        size = temp.tell()
        if not size or (expected_size is not None and size != int(expected_size)):
            raise RuntimeError(f"{day}: empty or incomplete CSV from {url}")

        temp.seek(0)
        s3.upload_fileobj(temp, bucket, key, ExtraArgs={"ContentType": "text/csv"})

    record = {
        "service_date": day,
        "source_dataset": "ist-daten-v2",
        "source_url": url,
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "success",
        "s3_uri": f"s3://{bucket}/{key}",
        "size_bytes": size,
        "sha256": digest.hexdigest(),
    }
    s3.put_object(
        Bucket=bucket,
        Key=f"{folder}/ingestion.json",
        Body=json.dumps(record).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"{day}: saved {size} bytes", flush=True)


def ingest_catalog(s3, bucket, pending):
    """Fetch the catalog once and ingest published CSVs for pending dates."""
    secret = boto3.client("secretsmanager").get_secret_value(SecretId=SECRET_ID)
    token = json.loads(secret["SecretString"])["ckan_api_key"]

    with open_source(CATALOG_API, token) as response:
        catalog = json.load(response)
    if not catalog.get("success"):
        raise RuntimeError("Ist-Daten catalog lookup failed")

    for resource in catalog["result"]["resources"]:
        # CKAN resource names can be plain strings or localized dictionaries.
        name = resource.get("name", "")
        names = name.values() if isinstance(name, dict) else [name]

        for label in names:
            match = CSV_DATE.fullmatch(label) if isinstance(label, str) else None
            if match and match[1] in pending:
                day = match[1]
                print(f"{day}: downloading published CSV", flush=True)
                save_csv(s3, bucket, day, resource["url"])
                pending.remove(day)
                break


def main():
    args = getResolvedOptions(sys.argv, ["DATA_BUCKET", "START_DATE"])
    bucket = args["DATA_BUCKET"]

    # End at yesterday in Swiss local time and recheck recent days for late files.
    yesterday = datetime.now(ZoneInfo("Europe/Zurich")).date() - timedelta(days=1)
    window_start = yesterday - timedelta(days=LOOKBACK_DAYS - 1)
    start = max(date.fromisoformat(args["START_DATE"]), window_start)
    days = [
        (start + timedelta(days=offset)).isoformat()
        for offset in range((yesterday - start).days + 1)
    ]

    s3 = boto3.client("s3")
    pending = {day for day in days if not completed(s3, bucket, day)}
    if pending:
        ingest_catalog(s3, bucket, pending)

    # Dates still absent from the catalog get another chance on the next run.
    if pending:
        missing = ", ".join(sorted(pending))
        print(f"Missing from catalog: {missing}", flush=True)

    complete_count = len(days) - len(pending)
    print(f"Daily ingestion: {complete_count}/{len(days)} dates in Bronze", flush=True)


if __name__ == "__main__":
    main()