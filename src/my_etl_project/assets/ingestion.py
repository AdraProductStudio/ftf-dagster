# src/my_etl_project/assets/ingestion.py
from dagster import (
    asset,
    AssetExecutionContext,
    MetadataValue,
    Output,
)
from my_etl_project.constants import S3_BUCKET, PUF_FOLDERS, CENTENE_PLANS_URL, CENTENE_S3_KEY, URL_RULES, S3_PREFIX_BASE, JSON_LOG_KEY
from my_etl_project.resources import s3_client_resource
from typing import List, Dict, Any, Optional
import csv
import io
import json
import logging
from pathlib import Path
import subprocess
import time
import requests
from requests.adapters import HTTPAdapter
from requests.exceptions import RequestException
from urllib3.util.retry import Retry
from botocore.exceptions import ClientError
from datetime import datetime, timezone


# Global cache for Centene
_centene_plans_cache = None


def build_session():
    session = requests.Session()
    retries = Retry(total=5, backoff_factor=0.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("http://", HTTPAdapter(max_retries=retries))
    session.mount("https://", HTTPAdapter(max_retries=retries))
    return session


def log_event_json(
    context: AssetExecutionContext,
    *,
    level: str,
    event: str,
    state: str,
    issuer_id: str,
    bucket: str,
    url: str,
    method: str,
    status: str,
    output_file: Optional[str] = None,
    file_size_mb: Optional[float] = None,
    duration_ms: Optional[int] = None,
    error_message: Optional[str] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> None:
    """Log events to S3 JSONL (adapted for Dagster context logging)."""
    log_obj = {
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "level": level,
        "event": event,
        "state": state,
        "issuer_id": issuer_id,
        "bucket": bucket,
        "url": url,
        "method": method,
        "status": status,
        "output_file": output_file,
        "file_size_mb": file_size_mb,
        "duration_ms": duration_ms,
        "error_message": error_message,
    }
    log_obj = {k: v for k, v in log_obj.items() if v is not None}
    if extra:
        log_obj.update(extra)

    line = json.dumps(log_obj) + "\n"
    context.log.info(f"Event log: {line.strip()}")  # Log to Dagster UI

    # Append to S3 (using resource)
    s3 = context.resources.s3_client
    try:
        try:
            resp = s3.get_object(Bucket=S3_BUCKET, Key=JSON_LOG_KEY)
            existing = resp["Body"].read()
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                existing = b""
            else:
                raise

        s3.put_object(
            Bucket=S3_BUCKET,
            Key=JSON_LOG_KEY,
            Body=existing + line.encode(),
            ContentType="application/json",
        )
    except Exception as e:
        context.log.error(f"Failed to write JSON log to S3: {e}")


def get_s3_key(state: str, bucket_name: str, filename: str) -> str:
    bucket_name_cap = bucket_name.capitalize()  # "Plans" or "Formulary"

    if bucket_name.lower() == "plans":
        if state.upper() == "GA":
            prefix = f"{S3_PREFIX_BASE}/{bucket_name_cap}/GA"
        else:
            prefix = f"{S3_PREFIX_BASE}/{bucket_name_cap}/FED"
    else:
        # Formulary and other buckets - keep original per-state logic
        if state.upper() == "GA":
            prefix = f"{S3_PREFIX_BASE}/{bucket_name_cap}/GA"
        else:
            prefix = f"{S3_PREFIX_BASE}/{bucket_name_cap}/FED/{state.upper()}"

    return f"{prefix}/{filename}"  # Return without s3a:// for upload


def upload_to_s3(
    context: AssetExecutionContext,
    local_path: Path,
    s3_key: str,
    state: str,
    issuer_id: str,
    bucket_name: str,
    url: str,
    filename: str,
    file_size_mb: float,
    duration_ms: int,
) -> bool:
    s3 = context.resources.s3_client
    try:
        s3.upload_file(str(local_path), S3_BUCKET, s3_key, ExtraArgs={"ContentType": "application/json"})
        context.log.info(f"Uploaded to s3://{S3_BUCKET}/{s3_key}")
        log_event_json(
            context,
            level="INFO",
            event="S3_UPLOAD_SUCCESS",
            state=state,
            issuer_id=issuer_id,
            bucket=bucket_name,
            url=url,
            method="curl",
            status="SUCCESS",
            error_message=None,
        )
        return True
    except ClientError as e:
        context.log.error(f"S3 upload failed for {s3_key}: {e}")
        log_event_json(
            context,
            level="ERROR",
            event="S3_UPLOAD_FAILED",
            state=state,
            issuer_id=issuer_id,
            bucket=bucket_name,
            url=url,
            method="curl",
            status="FAILURE",
            error_message=str(e),
        )
        return False


def download_centene_plans_once(context: AssetExecutionContext) -> bool:
    global _centene_plans_cache

    if _centene_plans_cache is not None:
        context.log.info("Using cached Centene plans data")
        return True

    temp_dir = Path("/tmp/json_downloader")
    temp_dir.mkdir(parents=True, exist_ok=True)
    temp_path = temp_dir / "ALL_STATES_CENTENE_AMB_PLANS.json"

    cmd = [
        "curl",
        "-L",
        "--fail",
        "--retry",
        "5",
        "--retry-delay",
        "5",
        "-o",
        str(temp_path),
        CENTENE_PLANS_URL,
    ]

    try:
        start = time.time()
        subprocess.run(cmd, check=True)
        if not temp_path.exists() or temp_path.stat().st_size == 0:
            raise RuntimeError("Centene plans file is missing or empty after download")
        duration = int((time.time() - start) * 1000)
        size_mb = round(temp_path.stat().st_size / (1024 * 1024), 2)

        # Upload to fixed S3 location
        if upload_to_s3(
            context,
            temp_path,
            CENTENE_S3_KEY,
            "ALL_STATES",
            "AMBETTER_CENTENE",
            "plans",
            CENTENE_PLANS_URL,
            "ALL_STATES_CENTENE_AMB_PLANS.json",
            size_mb,
            duration,
        ):
            log_event_json(
                context,
                level="INFO",
                event="PROCESS_SUCCESS",
                state="ALL_STATES",
                issuer_id="AMBETTER_CENTENE",
                bucket="plans",
                url=CENTENE_PLANS_URL,
                method="curl",
                status="SUCCESS",
                error_message=None,
            )
            context.log.info(f"Centene full plans saved to {CENTENE_S3_KEY}")
            _centene_plans_cache = True  # mark as done
            return True
        else:
            return False

    except Exception as e:
        context.log.error(f"Failed to download Centene plans: {e}")
        log_event_json(
            context,
            level="ERROR",
            event="PROCESS_FAIL",
            state="ALL_STATES",
            issuer_id="AMBETTER_CENTENE",
            bucket="plans",
            url=CENTENE_PLANS_URL,
            method="curl",
            status="FAILURE",
            error_message=str(e),
        )
        return False

    finally:
        if temp_path.exists():
            temp_path.unlink(missing_ok=True)


def fetch_and_store_to_s3(
    context: AssetExecutionContext,
    url: str,
    state: str,
    issuer_id: str,
    bucket_name: str,
    custom_filename: Optional[str] = None,
) -> bool:
    temp_dir = Path("/tmp/json_downloader")
    temp_dir.mkdir(parents=True, exist_ok=True)
    filename = custom_filename or f"{state}_{issuer_id}_{bucket_name.lower()}.json"
    local_path = temp_dir / filename

    cmd = [
        "curl",
        "-L",
        "--fail",
        "--retry",
        "5",
        "--retry-delay",
        "5",
        "-o",
        str(local_path),
        url,
    ]

    try:
        start = time.time()
        subprocess.run(cmd, check=True)
        if not local_path.exists() or local_path.stat().st_size == 0:
            raise RuntimeError(f"Downloaded file is missing/empty: {local_path}")

        s3_key = get_s3_key(state, bucket_name, filename)

        duration = int((time.time() - start) * 1000)
        size_mb = round(local_path.stat().st_size / (1024 * 1024), 2)

        if upload_to_s3(
            context,
            local_path,
            s3_key,
            state,
            issuer_id,
            bucket_name,
            url,
            filename,
            size_mb,
            duration,
        ):
            log_event_json(
                context,
                level="INFO",
                event="PROCESS_SUCCESS",
                state=state,
                issuer_id=issuer_id,
                bucket=bucket_name,
                url=url,
                method="curl",
                status="SUCCESS",
                output_file=filename,
                file_size_mb=size_mb,
                duration_ms=duration,
            )
            context.log.info(f"Stored: s3://{S3_BUCKET}/{s3_key}")
            return True
        return False

    except subprocess.CalledProcessError as e:
        err = (e.stderr or "").strip() or str(e)
        log_event_json(
            context,
            level="ERROR",
            event="PROCESS_FAIL",
            state=state,
            issuer_id=issuer_id,
            bucket=bucket_name,
            url=url,
            method="curl",
            status="FAILURE",
            error_message=err,
        )
        context.log.error(f"Download failed: {err}")
        return False
    except Exception as e:
        log_event_json(
            context,
            level="ERROR",
            event="PROCESS_FAIL",
            state=state,
            issuer_id=issuer_id,
            bucket=bucket_name,
            url=url,
            method="curl",
            status="FAILURE",
            error_message=str(e),
        )
        context.log.error(f"Processing failed: {e}")
        return False
    finally:
        if local_path.exists():
            local_path.unlink(missing_ok=True)


def fetch_json(
    context: AssetExecutionContext,
    session: requests.Session,
    url: str,
    state: str,
    issuer_id: str,
) -> Optional[Dict[str, Any]]:
    """Fetch index JSON with fallback to curl."""
    try:
        resp = session.get(url, timeout=(10, 60))
        resp.raise_for_status()
        data = resp.json()

        if isinstance(data, dict) and data.get("Code") in ["AuthenticationFailed", "AccessDenied"]:
            raise Exception(f"Azure error: {data}")

        log_event_json(
            context,
            level="INFO",
            event="FETCH_SUCCESS",
            state=state,
            issuer_id=issuer_id,
            bucket="index",
            url=url,
            method="requests",
            status="SUCCESS",
            error_message=None,
        )
        return data
    except Exception as e:
        log_event_json(
            context,
            level="ERROR",
            event="FETCH_FAIL",
            state=state,
            issuer_id=issuer_id,
            bucket="index",
            url=url,
            method="requests",
            status="FAILURE",
            error_message=str(e),
        )
        try:
            result = subprocess.run(
                ["curl", "-L", "--fail", "-sS", url],
                capture_output=True,
                text=True,
                timeout=120,
            )
            if result.returncode != 0:
                raise Exception(result.stderr)
            content = result.stdout.strip()
            if "AccessDenied" in content or "<Error>" in content:
                raise Exception("Curl response contains access error")
            data = json.loads(content)
            log_event_json(
                context,
                level="INFO",
                event="FETCH_SUCCESS",
                state=state,
                issuer_id=issuer_id,
                bucket="index",
                url=url,
                method="curl",
                status="SUCCESS",
                error_message=None,
            )
            return data
        except Exception as curl_err:
            log_event_json(
                context,
                level="ERROR",
                event="FETCH_FAIL",
                state=state,
                issuer_id=issuer_id,
                bucket="index",
                url=url,
                method="curl",
                status="FAILURE",
                error_message=str(curl_err),
            )
            return None


def url_matches_pattern(urls: List[str], state: str, issuer_id: str, bucket_name: str) -> Optional[str]:
    target = URL_RULES.get((bucket_name, state, issuer_id))
    if target and target in set(urls):
        return target
    return None


def process_row(
    context: AssetExecutionContext,
    session: requests.Session,
    row: Dict[str, str],
    results: Dict[str, Any],
):
    state = row["State"].strip().replace(" ", "_")
    issuer_id = row["Issuer ID"].strip()
    index_url = row["URL Submitted"].strip()

    context.log.info(f"Processing {state} - {issuer_id}")
    results["states_processed"].add(state)

    payload = fetch_json(context, session, index_url, state, issuer_id)
    if not payload:
        results["failed_downloads"] += 1
        return

    buckets = {
        "formulary": {"urls_key": "formulary_urls", "name": "formulary"},
        "plans": {"urls_key": "plan_urls", "name": "plans"},
    }

    for bucket_key, cfg in buckets.items():
        urls = payload.get(cfg["urls_key"], [])
        if not urls:
            continue

        bucket_name = cfg["name"]

        # Special handling for Centene full plans file
        if bucket_name == "plans" and len(urls) == 1 and urls[0] == CENTENE_PLANS_URL:
            context.log.info(f"Detected Centene plans file, downloading once")
            if download_centene_plans_once(context):
                context.log.info(f"Centene full plans stored at {CENTENE_S3_KEY}")
                results["successful_downloads"] += 1  # Count as success
            else:
                results["failed_downloads"] += 1
            continue  # skip normal processing for this bucket

        # Normal pattern matching
        matched_url = url_matches_pattern(urls, state, issuer_id, bucket_key)

        if matched_url:
            urls_to_process = [matched_url]
            context.log.info(f"Matched specific URL for {state}-{issuer_id} ({bucket_name})")
        else:
            urls_to_process = urls
            context.log.info(f"No match → processing all {len(urls)} URLs")

        multiple = len(urls_to_process) > 1

        for idx, url in enumerate(urls_to_process, 1):
            filename = f"{state}_{issuer_id}_{bucket_name.lower()}"
            if multiple:
                filename += f"_{idx}"
            filename += ".json"
            success = fetch_and_store_to_s3(
                context,
                url,
                state,
                issuer_id,
                bucket_name,
                custom_filename=filename,
            )
            if success:
                results["successful_downloads"] += 1
            else:
                results["failed_downloads"] += 1
                context.log.error(f"Failed to store {url}")


@asset(
    required_resource_keys={"s3_client"},
    group_name="ingestion",
)
def downloaded_raw_files(
    context: AssetExecutionContext,
    index_csv_paths: List[str],
) -> Output[Dict[str, Any]]:
    """Download index JSONs → download plan/formulary JSONs → upload to S3."""
    s3 = context.resources.s3_client
    session = build_session()

    results = {
        "processed_csvs": 0,
        "successful_downloads": 0,
        "failed_downloads": 0,
        "total_mb": 0.0,  # Note: We can't easily sum MB without modifying upload_to_s3 to return it, so this is placeholder
        "states_processed": set(),
    }

    for csv_key in index_csv_paths:
        # Download CSV content
        try:
            obj = s3.get_object(Bucket=S3_BUCKET, Key=csv_key)
            csv_content = obj["Body"].read().decode("utf-8")
        except Exception as e:
            context.log.error(f"Failed to read CSV {csv_key}: {e}")
            continue

        reader = csv.DictReader(io.StringIO(csv_content))

        for row in reader:
            process_row(context, session, row, results)

        results["processed_csvs"] += 1

    return Output(
        value=results,
        metadata={
            "processed_csv_files": results["processed_csvs"],
            "successful_files": results["successful_downloads"],
            "failed_files": results["failed_downloads"],
            "total_downloaded_mb": round(results["total_mb"], 4),
            "unique_states": MetadataValue.int(len(results["states_processed"])),
            "states_list": MetadataValue.json(list(results["states_processed"])),
        }
    )

@asset(
    required_resource_keys={"s3_client"},
    group_name="ingestion",
)
def index_csv_paths(context: AssetExecutionContext) -> List[str]:
    """List all index CSV files from the PUF folders in S3."""
    s3 = context.resources.s3_client
    csv_keys = []

    paginator = s3.get_paginator("list_objects_v2")
    for prefix in PUF_FOLDERS:
        for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key.endswith(".csv"):
                    csv_keys.append(key)

    context.add_output_metadata({"csv_file_count": len(csv_keys)})
    context.log.info(f"Found {len(csv_keys)} CSV index files")
    return csv_keys