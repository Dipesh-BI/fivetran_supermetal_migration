#!/usr/bin/env python3
"""
Supermetal Connector Management Script
Status checks, listing, fetching, and editing connectors via Supermetal API.

Usage:
  python3 manage_connectors.py status                                       # ping all 3 APIs
  python3 manage_connectors.py status <connector_id> [--api ...] [--raw]   # current state of one connector
  python3 manage_connectors.py list  [--api mongo|postgres|mysql]
  python3 manage_connectors.py info  <connector_id> [--api ...]
  python3 manage_connectors.py restart      <connector_id> [--api ...]
  python3 manage_connectors.py reinitialize <connector_id> [--api ...]
  python3 manage_connectors.py edit  <connector_id> --set path=value [--set ...] \\
                                     --apply restart|reinitialize [--api ...] [--dry-run]
"""

import argparse
import copy
import csv
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import requests
import urllib3

from create_connectors import build_headers, load_env, send_command

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

_ROOT_ENV = Path(__file__).parent.parent / ".env"
OUTPUT_DIR = Path(__file__).parent / "output"

# Hardcoded per CLAUDE.md — stable infra endpoints.
SUPERMETAL_APIS = {
    "mongo":    "https://supermetal-mongo.cars24.team",
    "postgres": "https://supermetal-postgres.cars24.team",
    "mysql":    "https://supermetal-mysql.cars24.team",
}

DEFAULT_API = "mongo"

# Note: Supermetal API uses the spelling "ReIntialize" (see CLAUDE.md). Keep as-is.
COMMAND_MAP = {"restart": "Restart", "reinitialize": "ReIntialize"}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def parse_value(raw: str):
    """Coerce CLI value via JSON so booleans/numbers/JSON snippets work; fall back to string."""
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def apply_set(payload: dict, dotted: str, value) -> None:
    """Walk a dotted path and set the leaf, creating intermediate dicts as needed."""
    keys = dotted.split(".")
    node = payload
    for k in keys[:-1]:
        if not isinstance(node.get(k), dict):
            node[k] = {}
        node = node[k]
    node[keys[-1]] = value


def extract_count(body) -> str:
    """Best-effort connector count from a list response."""
    if isinstance(body, list):
        return str(len(body))
    if isinstance(body, dict):
        for key in ("connectors", "items", "data"):
            if isinstance(body.get(key), list):
                return str(len(body[key]))
    return "?"


def unwrap_enum(v):
    """Supermetal encodes enums as single-key dicts ({'start': {}} == 'start'). Pass scalars through."""
    if isinstance(v, dict) and len(v) == 1:
        return next(iter(v.keys()))
    if v == {} or v is None:
        return "?"
    return v


# ---------------------------------------------------------------------------
# CSV audit logs (one rolling file per command type, appended each invocation)
# ---------------------------------------------------------------------------

INFO_CSV_NAME = "connector_info.csv"
INFO_CSV_HEADERS = [
    "timestamp", "api", "id", "name", "source_kind", "source_address", "source_user",
    "source_database", "source_replication", "skip_snapshot", "sink_kind", "sink_namespace",
    "spec_version", "write_mode", "truncate", "parquet_compression", "parquet_target_size_mb",
    "buffer_url", "cdc_flush_interval_ms", "disabled", "state", "status", "run_id", "created_at",
]


def now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def append_info_csv(row: dict) -> Path:
    """Append one row to output/connector_info.csv. Writes header on first creation."""
    OUTPUT_DIR.mkdir(exist_ok=True)
    path = OUTPUT_DIR / INFO_CSV_NAME
    is_new = not path.exists()
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=INFO_CSV_HEADERS, extrasaction="ignore")
        if is_new:
            writer.writeheader()
        writer.writerow({h: row.get(h, "") for h in INFO_CSV_HEADERS})
    print(f"  -> appended row to {path.relative_to(Path(__file__).parent)}")
    return path


def _info_row(envelope: dict, api: str) -> dict:
    """Flatten a connector envelope to a wide info CSV row."""
    conn = envelope.get("connector") or {}
    st = envelope.get("status") or {}
    source = conn.get("source") or {}
    src_kind = next(iter(source), "") if source else ""
    src_sub = source.get(src_kind) or {} if src_kind else {}
    cn = src_sub.get("connection") or {}
    rt = src_sub.get("replication_type") or {}
    rt_outer = next(iter(rt), "") if isinstance(rt, dict) and rt else ""
    rt_inner = rt.get(rt_outer) or {} if rt_outer else {}
    rt_mode = unwrap_enum(rt_inner.get("replication_mode")) if isinstance(rt_inner, dict) else ""
    skip_snap = rt_inner.get("skip_snapshot", "") if isinstance(rt_inner, dict) else ""

    sink = conn.get("sink") or {}
    sink_kind = next(iter(sink), "") if sink else ""
    sink_sub = sink.get(sink_kind) or {} if sink_kind else {}
    ns = sink_sub.get("target_namespace") or []
    wm = sink_sub.get("write_mode") or {}
    wm_label = next(iter(wm), "") if isinstance(wm, dict) and wm else ""
    pq = sink_sub.get("parquet") or {}
    buf = (conn.get("buffer") or {}).get("object_store") or {}
    cdc = (conn.get("limits") or {}).get("cdc") or {}

    return {
        "timestamp": now_iso(),
        "api": api,
        "id": conn.get("id", ""),
        "name": conn.get("name", ""),
        "source_kind": src_kind,
        "source_address": cn.get("address", ""),
        "source_user": cn.get("user", ""),
        "source_database": cn.get("database", ""),
        "source_replication": f"{rt_outer}/{rt_mode}" if rt_outer else "",
        "skip_snapshot": skip_snap,
        "sink_kind": sink_kind,
        "sink_namespace": ".".join(ns) if isinstance(ns, list) else "",
        "spec_version": sink_sub.get("spec_version", ""),
        "write_mode": wm_label,
        "truncate": sink_sub.get("truncate_table_if_exists", ""),
        "parquet_compression": pq.get("compression", ""),
        "parquet_target_size_mb": pq.get("target_file_size_mb", ""),
        "buffer_url": buf.get("url", ""),
        "cdc_flush_interval_ms": cdc.get("flush_interval_ms", ""),
        "disabled": conn.get("disabled", ""),
        "state": str(unwrap_enum(st.get("state"))),
        "status": str(unwrap_enum(st.get("status"))),
        "run_id": envelope.get("run_id", ""),
        "created_at": envelope.get("created_at", ""),
    }


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

def cmd_status_all_apis(sm_cfg: dict) -> int:
    """Ping GET /api/v1/connectors on all 3 Supermetal API endpoints."""
    headers = build_headers(sm_cfg)
    print(f"{'API':<10} {'Result':<12} {'Connectors':<12} {'Latency':<10}")
    print("-" * 48)
    all_ok = True
    for api, base in SUPERMETAL_APIS.items():
        url = f"{base}/api/v1/connectors"
        t0 = time.time()
        try:
            r = requests.get(url, headers=headers, timeout=15, verify=False)
            latency_ms = int((time.time() - t0) * 1000)
            count = "?"
            if r.status_code == 200:
                try:
                    count = extract_count(r.json())
                except Exception:
                    pass
            else:
                all_ok = False
            print(f"{api:<10} HTTP {r.status_code:<6} {count:<12} {latency_ms} ms")
        except requests.RequestException as e:
            all_ok = False
            print(f"{api:<10} {'ERROR':<12} {'-':<12} {'-':<10}  {e}")
    return 0 if all_ok else 1


def cmd_status_one(sm_cfg: dict, api: str, key: str, raw: bool) -> int:
    """Find the connector in GET /api/v1/connectors (by id or name) and print its status block."""
    code, connectors, body = _list_connectors(sm_cfg, api)
    print(f"GET {SUPERMETAL_APIS[api]}/api/v1/connectors -> HTTP {code}")
    if code != 200:
        print(str(body)[:500])
        return 1

    match = next((c for c in connectors if (c.get("connector") or {}).get("id") == key), None)
    if match is None:
        match = next((c for c in connectors if (c.get("connector") or {}).get("name") == key), None)

    if match is None:
        print(f"\nConnector '{key}' not found on api={api}. Available:")
        for c in connectors:
            cc = c.get("connector") or {}
            print(f"  id={cc.get('id', '?')}  name={cc.get('name', '?')}")
        return 1

    if raw:
        print(json.dumps(match, indent=2))
        return 0

    conn = match.get("connector") or {}
    st = match.get("status") or {}
    state = st.get("state")
    status = st.get("status")

    print()
    print(f"  id           : {conn.get('id', '?')}")
    print(f"  name         : {conn.get('name', '?')}")
    print(f"  database     : {_source_database(conn)}")
    print(f"  state        : {unwrap_enum(state)}")
    print(f"  status       : {unwrap_enum(status)}")
    print(f"  run_id       : {match.get('run_id', '?')}")
    print(f"  created_at   : {match.get('created_at', '?')}")
    print(f"  disabled     : {conn.get('disabled', False)}")

    # Surface failure reason if present.
    if isinstance(status, dict) and isinstance(status.get("failed"), dict):
        reason = status["failed"].get("reason")
        if reason:
            print("\n  failure reason (first 10 lines):")
            for line in str(reason).splitlines()[:10]:
                print(f"    {line}")
            if len(str(reason).splitlines()) > 10:
                print("    ... (use --raw for full reason)")

    return 0


def _list_connectors(sm_cfg: dict, api: str):
    """Return (status_code, connectors_list) for GET /api/v1/connectors."""
    url = f"{SUPERMETAL_APIS[api]}/api/v1/connectors"
    r = requests.get(url, headers=build_headers(sm_cfg), timeout=30, verify=False)
    if r.status_code != 200:
        return r.status_code, [], r.text
    body = r.json()
    if isinstance(body, dict):
        connectors = body.get("connectors") or body.get("items") or body.get("data") or []
    elif isinstance(body, list):
        connectors = body
    else:
        connectors = []
    return r.status_code, connectors, body


def _source_database(connector_cfg: dict) -> str:
    """Pull `source.<kind>.connection.database` regardless of source kind."""
    source = connector_cfg.get("source") or {}
    for kind in ("mongo", "postgres", "mysql", "sqlserver", "oracle"):
        sub = source.get(kind)
        if isinstance(sub, dict):
            db = (sub.get("connection") or {}).get("database")
            if db:
                return db
    return "?"


def cmd_list(sm_cfg: dict, api: str, raw: bool) -> int:
    code, connectors, body = _list_connectors(sm_cfg, api)
    print(f"GET {SUPERMETAL_APIS[api]}/api/v1/connectors -> HTTP {code}")
    if code != 200:
        print(str(body)[:500])
        return 1
    if raw:
        print(json.dumps(body, indent=2))
        return 0
    if not connectors:
        print("No connectors found.")
        return 0

    rows = []
    for c in connectors:
        conn = c.get("connector") or {}
        st = c.get("status") or {}
        rows.append({
            "id": conn.get("id", "?"),
            "name": conn.get("name", "?"),
            "database": _source_database(conn),
            "state": str(unwrap_enum(st.get("state"))),
            "status": str(unwrap_enum(st.get("status"))),
            "disabled": str(conn.get("disabled", False)),
        })

    cols = ["id", "name", "database", "state", "status", "disabled"]
    widths = {c: max(len(c), max(len(r[c]) for r in rows)) for c in cols}
    header = "  ".join(c.upper().ljust(widths[c]) for c in cols)
    print(f"\n{header}")
    print("-" * len(header))
    for row in rows:
        print("  ".join(row[c].ljust(widths[c]) for c in cols))
    print(f"\n{len(rows)} connector(s). Use --raw for full JSON.")
    return 0


def _render_connector(c: dict) -> None:
    """Pretty-print a connector envelope ({connector, status, run_id, created_at})."""
    conn = c.get("connector") or {}
    st = c.get("status") or {}

    print()
    print("[ Identity ]")
    print(f"  id           : {conn.get('id', '?')}")
    print(f"  name         : {conn.get('name', '?')}")
    print(f"  run_id       : {c.get('run_id', '?')}")
    print(f"  created_at   : {c.get('created_at', '?')}")
    print(f"  disabled     : {conn.get('disabled', False)}")

    state = st.get("state")
    status = st.get("status")
    print("\n[ Status ]")
    print(f"  state        : {unwrap_enum(state)}")
    print(f"  status       : {unwrap_enum(status)}")
    if isinstance(status, dict) and isinstance(status.get("failed"), dict):
        reason = status["failed"].get("reason")
        if reason:
            lines = str(reason).splitlines()
            print("  failure reason (first 10 lines):")
            for line in lines[:10]:
                print(f"    {line}")
            if len(lines) > 10:
                print("    ... (use --raw for full reason)")

    # Source
    source = conn.get("source") or {}
    src_kind = next(iter(source), None) if source else None
    if src_kind:
        sub = source.get(src_kind) or {}
        cn = sub.get("connection") or {}
        print(f"\n[ Source: {src_kind} ]")
        print(f"  address      : {cn.get('address', '?')}")
        if cn.get("port") is not None:
            print(f"  port         : {cn.get('port')}")
        print(f"  user         : {cn.get('user', '?')}")
        print(f"  database     : {cn.get('database', '?')}")
        rt = sub.get("replication_type")
        if isinstance(rt, dict) and rt:
            outer = next(iter(rt))
            inner = rt.get(outer) or {}
            mode = unwrap_enum(inner.get("replication_mode")) if isinstance(inner, dict) else None
            if mode and mode != "?":
                print(f"  replication  : {outer} / {mode}")
            else:
                print(f"  replication  : {outer}")
            if isinstance(inner, dict) and "skip_snapshot" in inner:
                print(f"  skip_snapshot: {inner.get('skip_snapshot')}")

    # Sink
    sink = conn.get("sink") or {}
    sink_kind = next(iter(sink), None) if sink else None
    if sink_kind:
        sub = sink.get(sink_kind) or {}
        print(f"\n[ Sink: {sink_kind} ]")
        rest = (sub.get("catalog") or {}).get("rest") or {}
        if rest:
            print(f"  catalog uri  : {rest.get('uri', '?')}")
            print(f"  warehouse    : {rest.get('warehouse', '?')}")
        ns = sub.get("target_namespace")
        if isinstance(ns, list):
            print(f"  namespace    : {'.'.join(ns)}")
        if sub.get("spec_version"):
            print(f"  spec_version : {sub.get('spec_version')}")
        wm = sub.get("write_mode")
        if isinstance(wm, dict) and wm:
            wm_key = next(iter(wm))
            payload = wm.get(wm_key) or {}
            extras = " (" + ", ".join(f"{k}={v}" for k, v in payload.items()) + ")" if payload else ""
            print(f"  write_mode   : {wm_key}{extras}")
        pq = sub.get("parquet") or {}
        if pq:
            print(f"  parquet      : {pq.get('compression')}/lvl={pq.get('compression_level')}, "
                  f"{pq.get('target_file_size_mb')}MB, {pq.get('version')}")
        if sub.get("truncate_table_if_exists") is not None:
            print(f"  truncate     : {sub.get('truncate_table_if_exists')}")
        ms = sub.get("migration_strategy") or {}
        if ms.get("allowed"):
            print(f"  migration    : allowed={ms.get('allowed')}")

    # Buffer
    buf = (conn.get("buffer") or {}).get("object_store") or {}
    if buf:
        opts = ", ".join(f"{o.get('name')}={o.get('value')}" for o in buf.get("options") or [])
        suffix = f" ({opts})" if opts else ""
        print("\n[ Buffer ]")
        print(f"  object_store : {buf.get('url', '?')}{suffix}")

    # Limits
    cdc = (conn.get("limits") or {}).get("cdc") or {}
    if cdc:
        print("\n[ Limits ]")
        if cdc.get("flush_interval_ms") is not None:
            print(f"  cdc.flush_interval_ms : {cdc.get('flush_interval_ms')}")
        if cdc.get("max_buffer_rows"):
            print(f"  cdc.max_buffer_rows   : {cdc.get('max_buffer_rows')}")


def cmd_info(sm_cfg: dict, api: str, connector_id: str, raw: bool) -> int:
    url = f"{SUPERMETAL_APIS[api]}/api/v1/connectors/{connector_id}"
    r = requests.get(url, headers=build_headers(sm_cfg), timeout=30, verify=False)
    print(f"GET {url} -> HTTP {r.status_code}")
    if r.status_code != 200:
        print(r.text[:500])
        return 1
    body = r.json()
    if raw:
        print(json.dumps(body, indent=2))
    else:
        _render_connector(body)
    append_info_csv(_info_row(body, api))
    return 0


def cmd_apply(sm_cfg: dict, api: str, connector_id: str, action: str) -> int:
    """POST /api/v1/connector/command/{id} with command=Restart or ReIntialize."""
    cmd_cfg = dict(sm_cfg)
    cmd_cfg["SUPERMETAL_URL"] = SUPERMETAL_APIS[api]
    api_command = COMMAND_MAP[action]
    code = send_command(connector_id, api_command, cmd_cfg)
    print(f"POST {SUPERMETAL_APIS[api]}/api/v1/connector/command/{connector_id} "
          f"(command={api_command}) -> HTTP {code}")
    return 0 if code == 200 else 1


def cmd_edit(sm_cfg: dict, api: str, connector_id: str, sets: list, apply_key: str, dry_run: bool) -> int:
    base = SUPERMETAL_APIS[api]
    headers = build_headers(sm_cfg)
    url = f"{base}/api/v1/connectors/{connector_id}"

    # 1. Fetch current config so PATCH preserves untouched fields.
    r = requests.get(url, headers=headers, timeout=30, verify=False)
    if r.status_code != 200:
        print(f"GET {url} -> HTTP {r.status_code}")
        print(r.text[:500])
        return 1
    body = r.json()

    # GET returns {connector, status, run_id, created_at}; PATCH takes the inner connector
    # block (same shape as create). Unwrap if wrapped, else assume body is already the connector.
    current = body.get("connector") if isinstance(body, dict) and isinstance(body.get("connector"), dict) else body

    # 2. Apply mutations (paths relative to the connector block).
    updated = copy.deepcopy(current)
    for pair in sets:
        if "=" not in pair:
            print(f"Bad --set value '{pair}', expected dotted.path=value")
            return 2
        path, raw = pair.split("=", 1)
        value = parse_value(raw.strip())
        apply_set(updated, path.strip(), value)
        print(f"  set {path.strip()} = {value!r}")

    if dry_run:
        print("\n[DRY-RUN] PATCH payload:")
        print(json.dumps(updated, indent=2))
        return 0

    # 3. PATCH the connector.
    pr = requests.patch(url, headers=headers, json=updated, timeout=30, verify=False)
    print(f"PATCH {url} -> HTTP {pr.status_code}")
    if pr.status_code not in (200, 201):
        print(pr.text[:500])
        return 1

    # 4. Send Restart or ReIntialize. send_command reads sm_cfg["SUPERMETAL_URL"], so set it.
    cmd_cfg = dict(sm_cfg)
    cmd_cfg["SUPERMETAL_URL"] = base
    api_command = COMMAND_MAP[apply_key]
    code = send_command(connector_id, api_command, cmd_cfg)
    print(f"{api_command}: HTTP {code}")
    return 0 if code == 200 else 1


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Manage Supermetal connectors")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_status = sub.add_parser(
        "status",
        help="No args: ping all 3 APIs. With <connector_id>: show that connector's current state.",
    )
    p_status.add_argument("connector_id", nargs="?", default=None)
    p_status.add_argument("--api", default=DEFAULT_API, choices=list(SUPERMETAL_APIS))
    p_status.add_argument("--raw", action="store_true", help="With connector_id: dump full history JSON")

    p_list = sub.add_parser("list", help="List all connectors on one API as a compact table")
    p_list.add_argument("--api", default=DEFAULT_API, choices=list(SUPERMETAL_APIS))
    p_list.add_argument("--raw", action="store_true", help="Dump full JSON instead of the table")

    p_info = sub.add_parser("info", help="Show one connector's full config + status as a structured view")
    p_info.add_argument("connector_id")
    p_info.add_argument("--api", default=DEFAULT_API, choices=list(SUPERMETAL_APIS))
    p_info.add_argument("--raw", action="store_true", help="Dump full JSON instead of structured view")

    p_restart = sub.add_parser("restart", help="Bounce a connector (keeps run history)")
    p_restart.add_argument("connector_id")
    p_restart.add_argument("--api", default=DEFAULT_API, choices=list(SUPERMETAL_APIS))

    p_reinit = sub.add_parser("reinitialize", help="Reinitialize a connector (fresh run_id, re-snapshots)")
    p_reinit.add_argument("connector_id")
    p_reinit.add_argument("--api", default=DEFAULT_API, choices=list(SUPERMETAL_APIS))

    p_edit = sub.add_parser("edit", help="Patch fields on a connector then restart/reinitialize")
    p_edit.add_argument("connector_id")
    p_edit.add_argument("--api", default=DEFAULT_API, choices=list(SUPERMETAL_APIS))
    p_edit.add_argument(
        "--set", action="append", default=[], metavar="path=value", required=True,
        help="Dot-path to set, e.g. limits.cdc.flush_interval_ms=1800000. "
             "Value is parsed as JSON (so true/false/123/[\"a\",\"b\"] work), else string.",
    )
    p_edit.add_argument(
        "--apply", choices=list(COMMAND_MAP), required=True,
        help="Command to send after PATCH: 'restart' or 'reinitialize'",
    )
    p_edit.add_argument("--dry-run", action="store_true", help="Print PATCH body, skip API write")

    args = parser.parse_args()
    sm_cfg = load_env(_ROOT_ENV)

    if args.cmd == "status":
        if args.connector_id:
            sys.exit(cmd_status_one(sm_cfg, args.api, args.connector_id, args.raw))
        sys.exit(cmd_status_all_apis(sm_cfg))
    if args.cmd == "list":
        sys.exit(cmd_list(sm_cfg, args.api, args.raw))
    if args.cmd == "info":
        sys.exit(cmd_info(sm_cfg, args.api, args.connector_id, args.raw))
    if args.cmd == "restart":
        sys.exit(cmd_apply(sm_cfg, args.api, args.connector_id, "restart"))
    if args.cmd == "reinitialize":
        sys.exit(cmd_apply(sm_cfg, args.api, args.connector_id, "reinitialize"))
    if args.cmd == "edit":
        sys.exit(cmd_edit(sm_cfg, args.api, args.connector_id, args.set, args.apply, args.dry_run))


if __name__ == "__main__":
    main()
