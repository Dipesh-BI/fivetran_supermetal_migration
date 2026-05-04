#!/usr/bin/env python3
"""
Supermetal Connector Creation Script
Reads connectors.csv, filters create_now=TRUE rows, and creates connectors via Supermetal API.
Supports connector types: mongo, mysql (extensible to postgres).
"""

import argparse
import csv
import json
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
_ROOT_ENV = Path(__file__).parent.parent / ".env"
SUPERMETAL_ENV = _ROOT_ENV
POLARIS_ENV = _ROOT_ENV

MONGO_SNAPSHOT_BUCKET = "supermetal-mongo-snapshots"
MONGO_SNAPSHOT_REGION = "ap-south-1"
FLUSH_INTERVAL_MS = 1800000  # must be > 1200000
ICEBERG_SPEC_VERSION = "V2"
MAX_RETRIES = 3
RETRY_BACKOFF = [2, 5, 10]

# Maps connector Type (case-insensitive) → env key for the Supermetal base URL
SUPERMETAL_URL_ENV_KEYS = {
    "mongo": "SUPERMETAL_URL_MONGO",
    "mysql": "SUPERMETAL_URL_MYSQL",
    "mysql_rds": "SUPERMETAL_URL_MYSQL",  # RDS MySQL uses the same endpoint
    "postgres": "SUPERMETAL_URL_POSTGRES",
    "postgresql": "SUPERMETAL_URL_POSTGRES",
}

# Column name in CSV that holds the Polaris catalog/warehouse key
CATALOG_COLUMN = "catalog_name- warehouse"

# Types that use Supermetal's mysql source (normalized to "mysql" in API payload)
MYSQL_TYPES = {"mysql", "mysql_rds"}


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
            # Strip both keys and values to handle header whitespace
            row = {k.strip(): v.strip() for k, v in row.items() if k and k.strip()}
            if row.get("create_now", "").upper() == "TRUE":
                rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# URL + config resolution
# ---------------------------------------------------------------------------

def get_supermetal_url(connector_type: str, env: dict) -> str:
    """
    Return the Supermetal base URL for the given connector type.
    Looks up SUPERMETAL_URL_{TYPE} in env; falls back to SUPERMETAL_URL.
    """
    key = SUPERMETAL_URL_ENV_KEYS.get(connector_type.lower())
    if key and key in env:
        return env[key].rstrip("/")
    if "SUPERMETAL_URL" in env:
        return env["SUPERMETAL_URL"].rstrip("/")
    raise ValueError(f"No Supermetal URL configured for type: {connector_type}")


def get_polaris_cfg(catalog_key: str, env: dict) -> dict:
    """
    Return Polaris credentials for the given catalog key.
    Looks up POLARIS_{CATALOG}_{FIELD} first; falls back to POLARIS_{FIELD}.
    catalog_key comes from the 'polaris_catalog' column in the CSV (e.g. 'cfspl').
    """
    prefix = f"POLARIS_{catalog_key.upper()}_" if catalog_key else ""

    def pick(field: str) -> str:
        return env.get(f"{prefix}{field}") or env.get(f"POLARIS_{field}", "")

    return {
        "POLARIS_URI": env.get("POLARIS_URI", ""),
        "POLARIS_TOKEN_ENDPOINT": env.get("POLARIS_TOKEN_ENDPOINT", ""),
        "POLARIS_WAREHOUSE": pick("WAREHOUSE"),
        "POLARIS_CLIENT_ID": pick("CLIENT_ID"),
        "POLARIS_CLIENT_SECRET": pick("CLIENT_SECRET"),
        "POLARIS_SCOPE": pick("SCOPE"),
    }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def extract_env(hostname: str, database: str = "") -> str:
    """Derive prod/staging/dev from hostname first, then database name as fallback."""
    for s in [hostname.lower(), database.lower()]:
        if "prod" in s:
            return "prod"
        if "staging" in s:
            return "staging"
        if "dev" in s:
            return "dev"
    return "unknown"


def slugify(text: str) -> str:
    """Convert text to a safe connector ID: lowercase, hyphens, no special chars."""
    text = text.lower().strip()
    text = re.sub(r"[^a-z0-9\-_]", "-", text)
    text = re.sub(r"-{2,}", "-", text)
    return text.strip("-")


def auto_connector_name(row: dict) -> str:
    """
    Generate connector name following the convention: {type}-{env}-{service_name}.
    mysql_rds is normalized to mysql. Env is derived from hostname + database name.
    """
    raw_type = row.get("Type", "").lower()
    normalized_type = "mysql" if raw_type in MYSQL_TYPES else raw_type
    env = extract_env(row.get("Host_name", ""), row.get("Database Name", ""))
    service = slugify(row.get("Service_name", "unknown"))
    return f"{normalized_type}-{env}-{service}"


def mask_password(password: str) -> str:
    if len(password) <= 4:
        return "****"
    return password[:2] + "****" + password[-2:]


# ---------------------------------------------------------------------------
# Shared Iceberg sink builder
# ---------------------------------------------------------------------------

def build_iceberg_sink(namespace: list, polaris_cfg: dict) -> dict:
    return {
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
            "migration_strategy": {"allowed": ["Add"]},
            "parquet": {
                "compression": "Zstd",
                "compression_level": 3,
                "target_file_size_mb": 512,
                "version": "V1",
            },
        }
    }


# ---------------------------------------------------------------------------
# Per-type payload builders
# ---------------------------------------------------------------------------

def build_mongo_payload(row: dict, polaris_cfg: dict) -> dict:
    connector_name = row["sm_connector_name"]
    connector_id = slugify(connector_name)
    namespace = [ns.strip() for ns in row.get("namespace", "").split(",") if ns.strip()]

    source = {
        "mongo": {
            "connection": {
                "address": "mongodb+srv://" + row["Host_name"].strip(),
                "port": int(row["Port"]),
                "user": row["Data Team user"].strip(),
                "password": row["Data Team Password"].strip(),
                "database": row["Database Name"].strip(),
            },
            "flatten_body": True,
            "replication_type": {
                "change_streams": {
                    "replication_mode": {
                        "schema_mode": {
                            "object_store": {
                                "url": f"s3://{MONGO_SNAPSHOT_BUCKET}",
                                "options": [{"name": "region", "value": MONGO_SNAPSHOT_REGION}],
                            }
                        }
                    }
                }
            },
        }
    }

    return {
        "id": connector_id,
        "name": connector_name,
        "source": source,
        "sink": build_iceberg_sink(namespace, polaris_cfg),
        "limits": {"cdc": {"flush_interval_ms": FLUSH_INTERVAL_MS}},
    }


def build_mysql_payload(row: dict, polaris_cfg: dict) -> dict:
    connector_name = row["sm_connector_name"]
    connector_id = slugify(connector_name)
    namespace = [ns.strip() for ns in row.get("namespace", "").split(",") if ns.strip()]

    # mysql_rds is normalized to "mysql" — Supermetal API uses the same source type for RDS.
    # No replication_type field for MySQL — binlog CDC is implicit, no option exposed in UI or API.
    source = {
        "mysql": {
            "connection": {
                "host": row["Host_name"].strip(),
                "port": int(row["Port"]),
                "user": row["Data Team user"].strip(),
                "password": row["Data Team Password"].strip(),
                "database": row["Database Name"].strip(),
            },
        }
    }

    return {
        "id": connector_id,
        "name": connector_name,
        "source": source,
        "sink": build_iceberg_sink(namespace, polaris_cfg),
        "limits": {"cdc": {"flush_interval_ms": FLUSH_INTERVAL_MS}},
        # No buffer block for MySQL
    }


def build_payload(row: dict, polaris_cfg: dict) -> dict:
    connector_type = row.get("Type", "").lower()
    if connector_type == "mongo":
        return build_mongo_payload(row, polaris_cfg)
    elif connector_type in MYSQL_TYPES:
        return build_mysql_payload(row, polaris_cfg)
    else:
        raise ValueError(
            f"Unsupported connector type: '{connector_type}'. "
            "Add a builder in create_connectors.py and document in CLAUDE.md."
        )


# ---------------------------------------------------------------------------
# Polaris namespace management
# ---------------------------------------------------------------------------

def get_polaris_token(polaris_cfg: dict) -> str:
    """Obtain a short-lived OAuth2 client_credentials token from Polaris."""
    resp = requests.post(
        polaris_cfg["POLARIS_TOKEN_ENDPOINT"],
        data={
            "grant_type": "client_credentials",
            "client_id": polaris_cfg["POLARIS_CLIENT_ID"],
            "client_secret": polaris_cfg["POLARIS_CLIENT_SECRET"],
            "scope": polaris_cfg["POLARIS_SCOPE"],
        },
        timeout=15,
        verify=False,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def ensure_namespace(namespace: list, polaris_cfg: dict) -> bool:
    """
    Create all namespace levels in Polaris if they don't exist.
    ["vehicle_info", "service"] → creates ["vehicle_info"] first, then ["vehicle_info", "service"].
    409 Conflict = already exists, treated as success.
    Returns False if Polaris is unreachable (caller warns and continues).
    """
    try:
        token = get_polaris_token(polaris_cfg)
    except (requests.ConnectionError, requests.Timeout) as e:
        print(f"  WARNING: Cannot reach Polaris ({e.__class__.__name__}) — skipping namespace creation.")
        print(f"  Create namespace {namespace} manually or from a machine on the VPN.")
        return False

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    base_url = (
        f"{polaris_cfg['POLARIS_URI'].rstrip('/')}"
        f"/v1/{polaris_cfg['POLARIS_WAREHOUSE']}/namespaces"
    )

    for depth in range(1, len(namespace) + 1):
        ns = namespace[:depth]
        try:
            resp = requests.post(
                base_url,
                headers=headers,
                json={"namespace": ns, "properties": {}},
                timeout=15,
                verify=False,
            )
        except (requests.ConnectionError, requests.Timeout) as e:
            print(f"  WARNING: Polaris unreachable during namespace create: {e.__class__.__name__}")
            return False
        if resp.status_code in (200, 201):
            print(f"  Created Polaris namespace: {ns}")
        elif resp.status_code == 409:
            print(f"  Polaris namespace already exists: {ns}")
        else:
            print(f"  WARNING: namespace create HTTP {resp.status_code}: {resp.text[:300]}")
    return True


# ---------------------------------------------------------------------------
# API client
# ---------------------------------------------------------------------------

def build_headers(sm_cfg: dict) -> dict:
    return {
        "Content-Type": "application/json",
        "CF-Access-Client-Id": sm_cfg["CLOUDFLARE_CLIENT_ID"],
        "CF-Access-Client-Secret": sm_cfg["CLOUDFARE_SECRET"],
        "Authorization": f"Bearer {sm_cfg['PASSPHRASE']}",
    }


def send_command(connector_id: str, command: str, base_url: str, sm_cfg: dict) -> int:
    """
    POST /api/v1/connector/command/{id}  (singular path).
    Valid commands: Start, Stop, Restart, ReIntialize, Delete.
    """
    url = f"{base_url}/api/v1/connector/command/{connector_id}"
    headers = build_headers(sm_cfg)
    try:
        response = requests.post(url, headers=headers, json={"command": command}, timeout=15, verify=False)
        return response.status_code
    except requests.RequestException:
        return 0


def create_connector(connector_id: str, payload: dict, base_url: str, sm_cfg: dict, dry_run: bool = False) -> dict:
    """
    Delete (if exists) → POST create → ReInitialize.
    Create endpoint: /api/v1/connectors/{id}  (plural)
    Command endpoint: /api/v1/connector/command/{id}  (singular)
    """
    url = f"{base_url}/api/v1/connectors/{connector_id}"
    headers = build_headers(sm_cfg)

    if dry_run:
        return {"success": None, "status_code": None, "body": payload, "url": url, "dry_run": True}

    del_code = send_command(connector_id, "Delete", base_url, sm_cfg)
    print(f"  Delete existing: HTTP {del_code}")
    if del_code == 200:
        time.sleep(2)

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
                    return {"success": False, "status_code": response.status_code, "body": body}
                time.sleep(1)
                ri_code = send_command(connector_id, "ReIntialize", base_url, sm_cfg)
                print(f"  ReInitialize: HTTP {ri_code}")
                return {"success": True, "status_code": response.status_code, "body": body}
            last_error = f"HTTP {response.status_code}: {response.text[:200]}"
        except requests.RequestException as e:
            last_error = str(e)

        if attempt < MAX_RETRIES - 1:
            wait = RETRY_BACKOFF[attempt]
            print(f"    Retry {attempt + 1}/{MAX_RETRIES - 1} in {wait}s... ({last_error})")
            time.sleep(wait)

    return {"success": False, "status_code": None, "body": f"Failed after {MAX_RETRIES} attempts: {last_error}"}


# ---------------------------------------------------------------------------
# Output handlers
# ---------------------------------------------------------------------------

def save_output(connector_id: str, data: dict, is_error: bool) -> Path:
    OUTPUT_DIR.mkdir(exist_ok=True)
    suffix = "_error" if is_error else "_success"
    out_path = OUTPUT_DIR / f"{connector_id}{suffix}.json"
    with open(out_path, "w") as f:
        json.dump(data, f, indent=2)
    return out_path


def update_status_md(results: list[dict]) -> None:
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

def test_connection(connector_type: str, sm_cfg: dict) -> None:
    """Hit GET /api/v1/connectors to verify auth and reachability for the given type."""
    base_url = get_supermetal_url(connector_type, sm_cfg)
    url = f"{base_url}/api/v1/connectors"

    cf_only_headers = {
        "CF-Access-Client-Id": sm_cfg["CLOUDFLARE_CLIENT_ID"],
        "CF-Access-Client-Secret": sm_cfg["CLOUDFARE_SECRET"],
    }

    print(f"Testing connection [{connector_type}]: {url}")
    print(f"  CF-Access-Client-Id: {sm_cfg['CLOUDFLARE_CLIENT_ID']}")

    try:
        response = requests.get(url, headers=cf_only_headers, timeout=15, verify=False)
        print(f"\n  HTTP {response.status_code}")

        content_type = response.headers.get("Content-Type", "")
        if "text/html" in content_type or "Sign in" in response.text[:200]:
            print("  -> Cloudflare returned a login page — service token not accepted.")
            print("     Check: Cloudflare Zero Trust > Access > Service Auth")
            return

        try:
            body = response.json()
            print(f"  Response: {json.dumps(body, indent=2)[:800]}")
        except Exception:
            print(f"  Response: {response.text[:500]}")

        if response.status_code in (200, 201):
            print("\nConnection OK — CF Access auth working.")
        elif response.status_code in (401, 403):
            print("\nAuth rejected — CF Access passed but API key may be wrong.")
        elif response.status_code == 404:
            print("\n404 — check SUPERMETAL_URL_* in .env")
        else:
            print(f"\nUnexpected status {response.status_code}.")

    except requests.ConnectionError as e:
        print(f"\nConnection error: {e}")
    except requests.Timeout:
        print("\nRequest timed out.")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Create Supermetal connectors from CSV")
    parser.add_argument("--dry-run", action="store_true", help="Print payloads without making API calls")
    parser.add_argument("--test-connection", metavar="TYPE",
                        help="Test API auth for given connector type (mongo/mysql/postgres), then exit")
    parser.add_argument("--type", metavar="TYPE", help="Only process connectors of this type (e.g. mongo, mysql)")
    parser.add_argument("--csv", default=str(CSV_PATH), help="Path to connectors CSV")
    args = parser.parse_args()

    csv_path = Path(args.csv)

    print("Loading configuration...")
    env = load_env(SUPERMETAL_ENV)

    if args.test_connection:
        test_connection(args.test_connection, env)
        sys.exit(0)

    print(f"Reading CSV: {csv_path}")
    rows = read_csv(csv_path)

    if not rows:
        print("No rows with create_now=TRUE found. Nothing to do.")
        sys.exit(0)

    if args.type:
        rows = [r for r in rows if r.get("Type", "").lower() in {args.type.lower(), f"{args.type.lower()}_rds"}]
        print(f"Filtered to type={args.type}: {len(rows)} connector(s).\n")
    else:
        print(f"Found {len(rows)} connector(s) to create.\n")

    results = []

    for row in rows:
        connector_type = row.get("Type", "").strip()
        if not connector_type:
            print(f"  SKIP: missing Type (service={row.get('Service_name')})")
            continue

        # Auto-generate connector name if not set in CSV; write back so payload builders see it
        connector_name = row.get("sm_connector_name", "").strip() or auto_connector_name(row)
        row["sm_connector_name"] = connector_name

        catalog_key = row.get(CATALOG_COLUMN, "").strip()
        polaris_cfg = get_polaris_cfg(catalog_key, env)

        connector_id = slugify(connector_name)
        db = row.get("Database Name", "?")
        host = row.get("Host_name", "?")
        env_label = extract_env(host, db)
        user = row.get("Data Team user", "?")
        pwd_masked = mask_password(row.get("Data Team Password", ""))

        print(f"[{connector_id}]  type={connector_type}  catalog={catalog_key or '(default)'}")
        print(f"  db={db}  env={env_label}  user={user}  password={pwd_masked}")

        try:
            base_url = get_supermetal_url(connector_type, env)
            payload = build_payload(row, polaris_cfg)
        except ValueError as e:
            print(f"  ERROR: {e}")
            results.append({"connector_id": connector_id, "success": False, "status_code": None, "body": str(e)})
            continue

        namespace = [ns.strip() for ns in row.get("namespace", "").split(",") if ns.strip()]

        if args.dry_run:
            print("  DRY-RUN payload:")
            display = json.loads(json.dumps(payload))
            for src_type in display.get("source", {}).values():
                if isinstance(src_type, dict) and "connection" in src_type:
                    src_type["connection"]["password"] = pwd_masked
            print(json.dumps(display, indent=4))
            result = create_connector(connector_id, payload, base_url, env, dry_run=True)
        else:
            result = create_connector(connector_id, payload, base_url, env, dry_run=False)
            status = "OK" if result["success"] else "FAIL"
            print(f"  {status}  HTTP {result.get('status_code', 'N/A')}")

        result["connector_id"] = connector_id
        results.append(result)

        is_error = not result.get("dry_run") and not result.get("success")
        out_path = save_output(connector_id, result, is_error=is_error)
        print(f"  Saved: {out_path.name}\n")

    update_status_md(results)
    print("Done. STATUS.md updated.")

    failed = [r for r in results if r.get("success") is False]
    if failed:
        print(f"\nWARNING: {len(failed)} connector(s) failed — check output/*_error.json")
        sys.exit(1)


if __name__ == "__main__":
    main()
