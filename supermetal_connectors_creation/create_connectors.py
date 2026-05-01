#!/usr/bin/env python3
"""
Supermetal Connector Creation Script
Reads connectors.csv, filters create_now=TRUE rows, and creates connectors via Supermetal API.
"""

import argparse
import csv
import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

CSV_PATH = Path(__file__).parent / "connectors.csv"
OUTPUT_DIR = Path(__file__).parent / "output"
STATUS_MD = Path(__file__).parent / "STATUS.md"
# Both supermetal and polaris config are now in the single root .env
_ROOT_ENV = Path(__file__).parent.parent / ".env"
SUPERMETAL_ENV = _ROOT_ENV
POLARIS_ENV = _ROOT_ENV

MONGO_SNAPSHOT_BUCKET = "supermetal-mongo-snapshots"
MONGO_SNAPSHOT_REGION = "ap-south-1"
FLUSH_INTERVAL_MS = 1800000  # > 1200000 as required
ICEBERG_SPEC_VERSION = "V3"
MAX_RETRIES = 3
RETRY_BACKOFF = [2, 5, 10]  # seconds between retries


# ---------------------------------------------------------------------------
# Env loader
# ---------------------------------------------------------------------------

def load_env(filepath: Path) -> dict:
    """Parse a .env file into a dict, ignoring comments and blank lines."""
    config = {}
    with open(filepath) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" in line:
                key, _, value = line.partition("=")
                config[key.strip()] = value.strip()
    return config


# ---------------------------------------------------------------------------
# CSV reader
# ---------------------------------------------------------------------------

def read_csv(filepath: Path) -> list[dict]:
    """Return rows from CSV where create_now is TRUE (case-insensitive)."""
    rows = []
    with open(filepath, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Handle multi-line service names (quoted cells with newlines)
            row = {k: v.strip() for k, v in row.items()}
            if row.get("create_now", "").upper() == "TRUE":
                rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def extract_env_from_host(hostname: str) -> str:
    """Derive environment label from hostname prefix (prod/staging/dev)."""
    hostname = hostname.lower()
    if hostname.startswith("prod"):
        return "prod"
    if hostname.startswith("staging"):
        return "staging"
    if hostname.startswith("dev"):
        return "dev"
    return "unknown"


def slugify(text: str) -> str:
    """Convert text to a safe connector ID: lowercase, hyphens, no special chars."""
    text = text.lower().strip()
    text = re.sub(r"[^a-z0-9\-_]", "-", text)
    text = re.sub(r"-{2,}", "-", text)
    return text.strip("-")


def mask_password(password: str) -> str:
    """Return masked version for logging."""
    if len(password) <= 4:
        return "****"
    return password[:2] + "****" + password[-2:]


# ---------------------------------------------------------------------------
# Payload builder
# ---------------------------------------------------------------------------

def build_payload(row: dict, polaris_cfg: dict) -> dict:
    """
    Build the full connector creation payload for a MongoDB → Iceberg connector.

    NOTE: The mongo source field names are inferred from the postgres pattern in the
    Supermetal docs. If the API returns 400, check the exact field names against:
    https://docs.supermetal.io/docs/api/validateSource/
    """
    connector_name = row["sm_connector_name"]
    connector_id = slugify(connector_name)

    namespace = [ns.strip() for ns in row.get("namespace", "").split(",") if ns.strip()]

    source_payload = {
        "mongo": {
            "connection": {
                "address": "mongodb+srv://" + row["Host_name"].strip(),
                "port": int(row["Port"]),
                "user": row["Data Team user"].strip(),
                "password": row["Data Team Password"].strip(),
                "database": row["Database Name"].strip(),
            },
            "replication_type": {"change_streams": {"replication_mode": {"schema_mode": {}}}},
        }
    }

    sink_payload = {
        "iceberg": {
            "catalog": {
                "rest": {
                    "uri": polaris_cfg["POLARIS_URI"],
                    "warehouse": polaris_cfg["POLARIS_WAREHOUSE"],
                    "auth": {
                        "oauth2": {
                            "token_endpoint": polaris_cfg["POLARIS_TOKEN_ENDPOINT"],
                            "client_id": polaris_cfg["POLARIS_CLIENT_ID"],
                            "client_secret": polaris_cfg["POLARIS_CLIENT_SECRET"],
                            "scope": polaris_cfg["POLARIS_SCOPE"],
                        }
                    }
                }
            },
            "target_namespace": namespace,
            "truncate_table_if_exists": True,
            "spec_version": ICEBERG_SPEC_VERSION,
            "write_mode": {"merge_on_read": {}},
            "parquet": {
                "compression": "Zstd",
                "compression_level": 3,
                "target_file_size_mb": 512,
                "version": "V1",
            },
        }
    }

    return {
        "id": connector_id,
        "name": connector_name,
        "source": source_payload,
        "sink": sink_payload,
        "buffer": {"object_store": {"url": f"s3://{MONGO_SNAPSHOT_BUCKET}", "options": [["region", MONGO_SNAPSHOT_REGION]]}},
        "limits": {"cdc": {"flush_interval_ms": FLUSH_INTERVAL_MS}},
    }


# ---------------------------------------------------------------------------
# API client
# ---------------------------------------------------------------------------

def build_headers(sm_cfg: dict) -> dict:
    """Construct request headers for Supermetal API (Cloudflare Access + auth)."""
    return {
        "Content-Type": "application/json",
        "CF-Access-Client-Id": sm_cfg["CLOUDFLARE_CLIENT_ID"],
        "CF-Access-Client-Secret": sm_cfg["CLOUDFARE_SECRET"],
        # PASSPHRASE used as Bearer token — adjust if API uses a different header
        "Authorization": f"Bearer {sm_cfg['PASSPHRASE']}",
    }


def send_command(connector_id: str, command: str, sm_cfg: dict) -> int:
    """
    POST /api/v1/connector/command/{connector_id} (singular path).
    Valid commands: Start, Stop, Restart, ReIntialize, Delete.
    Returns HTTP status code.
    """
    base_url = sm_cfg["SUPERMETAL_URL"].rstrip("/")
    url = f"{base_url}/api/v1/connector/command/{connector_id}"
    headers = build_headers(sm_cfg)
    try:
        response = requests.post(url, headers=headers, json={"command": command}, timeout=15, verify=False)
        return response.status_code
    except requests.RequestException:
        return 0


def create_connector(connector_id: str, payload: dict, sm_cfg: dict, dry_run: bool = False) -> dict:
    """
    Delete (if exists) → POST create → ReIntialize.
    Uses /api/v1/connector/command/{id} (singular) for delete and reinitialize.
    Uses /api/v1/connectors/{id} (plural) for create.
    """
    base_url = sm_cfg["SUPERMETAL_URL"].rstrip("/")
    url = f"{base_url}/api/v1/connectors/{connector_id}"
    headers = build_headers(sm_cfg)

    if dry_run:
        return {
            "success": None,
            "status_code": None,
            "body": payload,
            "url": url,
            "dry_run": True,
        }

    # Step 1: delete existing connector (ignore errors — may not exist)
    del_code = send_command(connector_id, "Delete", sm_cfg)
    print(f"  Delete existing: HTTP {del_code}")
    if del_code == 200:
        time.sleep(2)  # brief pause to let deletion propagate

    # Step 2: create connector
    last_error = None
    for attempt in range(MAX_RETRIES):
        try:
            response = requests.post(url, headers=headers, json=payload, timeout=30, verify=False)
            if response.status_code < 500:
                try:
                    body = response.json()
                except Exception:
                    body = response.text
                if response.status_code not in (200, 201):
                    return {
                        "success": False,
                        "status_code": response.status_code,
                        "body": body,
                    }
                # Step 3: reinitialize for fresh history
                time.sleep(1)
                ri_code = send_command(connector_id, "ReIntialize", sm_cfg)
                print(f"  ReInitialize: HTTP {ri_code}")
                return {
                    "success": True,
                    "status_code": response.status_code,
                    "body": body,
                }
            last_error = f"HTTP {response.status_code}: {response.text[:200]}"
        except requests.RequestException as e:
            last_error = str(e)

        if attempt < MAX_RETRIES - 1:
            wait = RETRY_BACKOFF[attempt]
            print(f"    Retry {attempt + 1}/{MAX_RETRIES - 1} in {wait}s... ({last_error})")
            time.sleep(wait)

    return {
        "success": False,
        "status_code": None,
        "body": f"Failed after {MAX_RETRIES} attempts: {last_error}",
    }


# ---------------------------------------------------------------------------
# Output handlers
# ---------------------------------------------------------------------------

def save_output(connector_id: str, data: dict, is_error: bool) -> Path:
    """Save API response or error to output/{connector_id}.json."""
    OUTPUT_DIR.mkdir(exist_ok=True)
    suffix = "_error" if is_error else "_success"
    out_path = OUTPUT_DIR / f"{connector_id}{suffix}.json"
    with open(out_path, "w") as f:
        json.dump(data, f, indent=2)
    return out_path


def update_status_md(results: list[dict]) -> None:
    """Append a run summary block to STATUS.md."""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    successes = [r for r in results if r.get("success") is True]
    failures = [r for r in results if r.get("success") is False]
    dry_runs = [r for r in results if r.get("dry_run")]

    lines = [
        f"\n## Run: {timestamp}\n",
        f"- Total processed: {len(results)}",
        f"- Succeeded: {len(successes)}",
        f"- Failed: {len(failures)}",
        f"- Dry-run: {len(dry_runs)}",
        "",
    ]

    for r in results:
        status = "DRY-RUN" if r.get("dry_run") else ("OK" if r["success"] else "FAIL")
        lines.append(f"  - [{status}] `{r['connector_id']}` — {r.get('status_code', 'N/A')}")

    with open(STATUS_MD, "a") as f:
        f.write("\n".join(lines) + "\n")


# ---------------------------------------------------------------------------
# Connection test
# ---------------------------------------------------------------------------

def test_connection(sm_cfg: dict) -> None:
    """Hit GET /api/v1/connectors to verify auth and reachability — no payload needed."""
    base_url = sm_cfg["SUPERMETAL_URL"].rstrip("/")
    url = f"{base_url}/api/v1/connectors"

    # Cloudflare Access service token only — no Authorization header
    cf_only_headers = {
        "CF-Access-Client-Id": sm_cfg["CLOUDFLARE_CLIENT_ID"],
        "CF-Access-Client-Secret": sm_cfg["CLOUDFARE_SECRET"],
    }

    print(f"Testing connection to: {url}")
    print(f"  CF-Access-Client-Id : {sm_cfg['CLOUDFLARE_CLIENT_ID']}")
    print(f"  CF-Access-Client-Secret: ****{sm_cfg['CLOUDFARE_SECRET'][-6:]}")

    try:
        response = requests.get(url, headers=cf_only_headers, timeout=15, verify=False)
        print(f"\n  HTTP {response.status_code}")

        content_type = response.headers.get("Content-Type", "")
        if "text/html" in content_type or "Sign in" in response.text[:200]:
            print("  -> Cloudflare returned a login page — service token not accepted.")
            print("     Possible causes:")
            print("       1. CF Access service token has expired or been revoked")
            print("       2. CLOUDFLARE_CLIENT_ID / CLOUDFARE_SECRET values are wrong")
            print("       3. This token does not have access to this application")
            print("\nVerify the token at: Cloudflare Zero Trust > Access > Service Auth")
            return

        try:
            body = response.json()
            print(f"  Response: {json.dumps(body, indent=2)[:800]}")
        except Exception:
            print(f"  Response: {response.text[:500]}")

        if response.status_code in (200, 201):
            print("\nConnection OK — CF Access auth working.")
        elif response.status_code in (401, 403):
            print("\nAuth rejected by Supermetal — CF Access passed but API key may be wrong.")
        elif response.status_code == 404:
            print("\n404 — endpoint path may differ. Check SUPERMETAL_URL in supermetal.env.")
        else:
            print(f"\nUnexpected status {response.status_code}.")

    except requests.ConnectionError as e:
        print(f"\nConnection error — cannot reach host: {e}")
    except requests.Timeout:
        print("\nRequest timed out — host unreachable or slow.")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Create Supermetal connectors from CSV")
    parser.add_argument("--dry-run", action="store_true", help="Print payloads without making API calls")
    parser.add_argument("--test-connection", action="store_true", help="Test API auth and reachability, then exit")
    parser.add_argument("--csv", default=str(CSV_PATH), help="Path to connectors CSV")
    args = parser.parse_args()

    csv_path = Path(args.csv)

    print("Loading configuration...")
    sm_cfg = load_env(SUPERMETAL_ENV)
    polaris_cfg = load_env(POLARIS_ENV)

    if args.test_connection:
        test_connection(sm_cfg)
        sys.exit(0)

    print(f"Reading CSV: {csv_path}")
    rows = read_csv(csv_path)

    if not rows:
        print("No rows with create_now=TRUE found. Nothing to do.")
        sys.exit(0)

    print(f"Found {len(rows)} connector(s) to create.\n")

    results = []

    for row in rows:
        connector_name = row.get("sm_connector_name", "").strip()
        if not connector_name:
            print(f"  SKIP: Row missing sm_connector_name (service={row.get('Service_name')})")
            continue

        connector_id = slugify(connector_name)
        db = row.get("Database Name", "?")
        host = row.get("Host_name", "?")
        env = extract_env_from_host(host)
        user = row.get("Data Team user", "?")
        pwd_masked = mask_password(row.get("Data Team Password", ""))

        print(f"[{connector_id}]")
        print(f"  db={db}  env={env}  user={user}  password={pwd_masked}")

        payload = build_payload(row, polaris_cfg)

        if args.dry_run:
            print("  DRY-RUN payload:")
            # Mask password in printed output
            display = json.loads(json.dumps(payload))
            display["source"]["mongo"]["connection"]["password"] = pwd_masked
            print(json.dumps(display, indent=4))
            result = create_connector(connector_id, payload, sm_cfg, dry_run=True)
        else:
            result = create_connector(connector_id, payload, sm_cfg, dry_run=False)
            status = "OK" if result["success"] else "FAIL"
            print(f"  {status}  HTTP {result.get('status_code', 'N/A')}")

        result["connector_id"] = connector_id
        results.append(result)

        is_error = not result.get("dry_run") and not result.get("success")
        out_path = save_output(connector_id, result, is_error=is_error)
        print(f"  Saved: {out_path.name}\n")

    update_status_md(results)
    print(f"Done. STATUS.md updated.")

    failed = [r for r in results if r.get("success") is False]
    if failed:
        print(f"\nWARNING: {len(failed)} connector(s) failed — check output/*_error.json")
        sys.exit(1)


if __name__ == "__main__":
    main()
