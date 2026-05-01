from __future__ import annotations

import csv
import io
from datetime import datetime, timezone
from pathlib import Path

from .checkpoint import CheckpointStore


_HTML_TEMPLATE = """<!DOCTYPE html>
<html><head><meta charset="utf-8">
<title>Fivetran Migration Report</title>
<style>
body {{ font-family: monospace; padding: 20px; }}
table {{ border-collapse: collapse; width: 100%; margin-top: 16px; }}
th, td {{ border: 1px solid #ccc; padding: 6px 10px; text-align: left; font-size: 12px; }}
th {{ background: #333; color: #fff; }}
.SUCCESS {{ background: #d4edda; }} .FAILED {{ background: #f8d7da; }}
.SKIPPED {{ background: #fff3cd; }} .PENDING {{ background: #e2e3e5; }}
.RUNNING {{ background: #cce5ff; }}
.summary {{ display: flex; gap: 16px; margin-bottom: 20px; }}
.chip {{ padding: 8px 14px; border-radius: 6px; font-weight: bold; font-size: 14px; }}
</style></head>
<body>
<h2>Fivetran → Iceberg Migration Report</h2>
<p>Generated: {ts}</p>
<div class="summary">
  {summary_chips}
</div>
<table>
<tr>
  <th>Account</th><th>DB</th><th>Schema</th><th>Table</th>
  <th>ETL Source</th><th>Gap Strategy</th>
  <th>Backup</th><th>Schema Diff</th><th>Data Gap</th><th>View</th><th>Smoke</th>
  <th>Overall</th><th>SF Rows</th><th>Ice Rows</th><th>Post Ice</th><th>Error</th>
</tr>
{rows}
</table>
</body></html>
"""

_CHIP_COLORS = {
    "SUCCESS": "#28a745", "FAILED": "#dc3545",
    "SKIPPED": "#ffc107", "PENDING": "#6c757d", "RUNNING": "#007bff",
}


def generate_report(checkpoint: CheckpointStore, output_dir: str = ".") -> dict[str, str]:
    records = checkpoint.get_all()
    summary = checkpoint.summary()
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    out = Path(output_dir)
    stem = datetime.now(timezone.utc).strftime("report_%Y%m%d_%H%M%S")

    # CSV
    csv_path = out / f"{stem}.csv"
    _write_csv(records, csv_path)

    # HTML
    html_path = out / f"{stem}.html"
    _write_html(records, summary, ts, html_path)

    return {"csv": str(csv_path), "html": str(html_path)}


def _write_csv(records: list[dict], path: Path) -> None:
    if not records:
        return
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)


def _write_html(records: list[dict], summary: dict, ts: str, path: Path) -> None:
    chips = "".join(
        f'<div class="chip" style="background:{_CHIP_COLORS.get(s,"#eee")};color:#fff">'
        f'{s}: {cnt}</div>'
        for s, cnt in sorted(summary.items())
    )
    rows_html = "".join(_row_html(r) for r in records)
    html = _HTML_TEMPLATE.format(ts=ts, summary_chips=chips, rows=rows_html)
    path.write_text(html, encoding="utf-8")


def _row_html(r: dict) -> str:
    status = r.get("overall_status", "PENDING")
    error = (r.get("error_message") or "")[:120]
    return (
        f'<tr class="{status}">'
        f"<td>{r['account']}</td><td>{r['source_database']}</td>"
        f"<td>{r['source_schema']}</td><td>{r['source_table']}</td>"
        f"<td>{r['etl_source']}</td><td>{r['gap_fill_strategy']}</td>"
        f"<td>{r['step_backup']}</td><td>{r['step_schema_diff']}</td>"
        f"<td>{r['step_data_gap']}</td><td>{r['step_view']}</td>"
        f"<td>{r['step_smoke_test']}</td>"
        f'<td><b>{status}</b></td>'
        f"<td>{r.get('pre_count_sf','')}</td><td>{r.get('pre_count_ice','')}</td>"
        f"<td>{r.get('post_count_ice','')}</td>"
        f"<td>{error}</td>"
        "</tr>"
    )
