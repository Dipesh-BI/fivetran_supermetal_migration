"""
report/generator.py — HTML report generation.

Takes the collected ValidationResult objects and produces a self-contained
HTML file with colour-coded tables for each check.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Optional

from validators.table_existence import TableExistenceResult
from validators.row_count import RowCountResult
from validators.schema_compare import SchemaComparisonResult


# ── Result container ──────────────────────────────────────────────────────────

@dataclass
class ValidationResult:
    mapping_label: str
    snowflake_account: str
    snowflake_db: str
    snowflake_schema: str
    starrocks_namespace: str
    table_existence: Optional[TableExistenceResult] = None
    row_counts: list[RowCountResult] = field(default_factory=list)
    schema_comparisons: list[SchemaComparisonResult] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def overall_status(self) -> str:
        if self.errors:
            return "ERROR"
        statuses = set()
        if self.table_existence:
            statuses.add(self.table_existence.status)
        for r in self.row_counts:
            statuses.add(r.status)
        for s in self.schema_comparisons:
            statuses.add(s.status)
        if "ERROR" in statuses:
            return "ERROR"
        if "MISMATCH" in statuses or "WARNING" in statuses:
            return "WARNING"
        if "SKIP" in statuses and not (statuses - {"SKIP", "OK"}):
            return "WARNING"
        return "OK"


# ── Colour helpers ────────────────────────────────────────────────────────────

_STATUS_COLOR = {
    "OK":       "#2ecc71",
    "WARNING":  "#f39c12",
    "ERROR":    "#e74c3c",
    "MISMATCH": "#e67e22",
    "SKIP":     "#95a5a6",
}

def _badge(status: str) -> str:
    color = _STATUS_COLOR.get(status, "#bdc3c7")
    return (
        f'<span style="background:{color};color:#fff;padding:2px 8px;'
        f'border-radius:4px;font-size:12px;font-weight:600">{status}</span>'
    )


def _pct_color(pct: Optional[float], delta: Optional[int]) -> str:
    if pct is None:
        return "#95a5a6"
    if delta is None or delta >= 0:
        return "#2ecc71"   # SR ahead or equal — green
    if abs(pct) <= 1.0:
        return "#2ecc71"
    if abs(pct) <= 5.0:
        return "#f39c12"
    return "#e74c3c"


# ── Section builders ──────────────────────────────────────────────────────────

def _section_table_existence(result: ValidationResult) -> str:
    te = result.table_existence
    if te is None:
        return "<p><em>Table existence check was not run.</em></p>"

    rows_html = ""
    for t in sorted(te.snowflake_tables | te.starrocks_tables):
        in_sf = "✓" if t in te.snowflake_tables else "✗"
        in_sr = "✓" if t in te.starrocks_tables else "✗"
        sf_color = "#2ecc71" if in_sf == "✓" else "#e74c3c"
        sr_color = "#2ecc71" if in_sr == "✓" else "#e74c3c"
        rows_html += (
            f"<tr>"
            f"<td>{t}</td>"
            f'<td style="color:{sf_color};font-weight:600">{in_sf}</td>'
            f'<td style="color:{sr_color};font-weight:600">{in_sr}</td>'
            f"</tr>"
        )

    summary = (
        f"<p>Snowflake: <strong>{len(te.snowflake_tables)}</strong> tables | "
        f"StarRocks: <strong>{len(te.starrocks_tables)}</strong> tables | "
        f"Missing in StarRocks: <strong style='color:#e74c3c'>{len(te.missing_in_starrocks)}</strong> | "
        f"Extra in StarRocks: <strong style='color:#f39c12'>{len(te.missing_in_snowflake)}</strong></p>"
    )

    if te.error:
        summary += f'<p style="color:#e74c3c">⚠ {te.error}</p>'

    return f"""
    {summary}
    <div style="max-height:400px;overflow-y:auto">
    <table>
      <thead><tr><th>Table</th><th>In Snowflake</th><th>In StarRocks</th></tr></thead>
      <tbody>{rows_html}</tbody>
    </table>
    </div>
    """


def _section_row_counts(result: ValidationResult) -> str:
    if not result.row_counts:
        return "<p><em>Row count check was not run.</em></p>"

    rows_html = ""
    for rc in result.row_counts:
        sf_cnt = f"{rc.snowflake_count:,}" if rc.snowflake_count is not None else "—"
        sr_cnt = f"{rc.starrocks_count:,}" if rc.starrocks_count is not None else "—"
        delta_str = (
            f"{rc.delta:+,}" if rc.delta is not None else "—"
        )
        pct_str = (
            f"{rc.delta_pct:+.2f}%" if rc.delta_pct is not None else "—"
        )
        pct_col = _pct_color(rc.delta_pct, rc.delta)
        rows_html += (
            f"<tr>"
            f"<td>{rc.table_name}</td>"
            f"<td style='text-align:right'>{sf_cnt}</td>"
            f"<td style='text-align:right'>{sr_cnt}</td>"
            f"<td style='text-align:right'>{delta_str}</td>"
            f"<td style='text-align:right;color:{pct_col};font-weight:600'>{pct_str}</td>"
            f"<td>{_badge(rc.status)}</td>"
            f"<td style='font-size:12px;color:#555'>{rc.note}</td>"
            f"</tr>"
        )

    ok = sum(1 for r in result.row_counts if r.status == "OK")
    warn = sum(1 for r in result.row_counts if r.status == "WARNING")
    err = sum(1 for r in result.row_counts if r.status == "ERROR")
    skip = sum(1 for r in result.row_counts if r.status == "SKIP")

    summary = (
        f"<p>OK: <strong style='color:#2ecc71'>{ok}</strong> | "
        f"Warning: <strong style='color:#f39c12'>{warn}</strong> | "
        f"Error: <strong style='color:#e74c3c'>{err}</strong> | "
        f"Skipped: <strong style='color:#95a5a6'>{skip}</strong></p>"
        f"<p style='font-size:12px;color:#666'>Note: positive delta = StarRocks is ahead (expected for real-time sync). "
        f"Negative delta = StarRocks may be missing rows.</p>"
    )

    return f"""
    {summary}
    <div style="max-height:500px;overflow-y:auto">
    <table>
      <thead>
        <tr>
          <th>Table</th>
          <th>Snowflake Rows</th>
          <th>StarRocks Rows</th>
          <th>Delta</th>
          <th>Delta %</th>
          <th>Status</th>
          <th>Note</th>
        </tr>
      </thead>
      <tbody>{rows_html}</tbody>
    </table>
    </div>
    """


def _section_schema(result: ValidationResult) -> str:
    if not result.schema_comparisons:
        return "<p><em>Schema comparison was not run.</em></p>"

    ok = sum(1 for s in result.schema_comparisons if s.status == "OK")
    mismatch = sum(1 for s in result.schema_comparisons if s.status == "MISMATCH")
    error = sum(1 for s in result.schema_comparisons if s.status == "ERROR")

    summary = (
        f"<p>OK: <strong style='color:#2ecc71'>{ok}</strong> | "
        f"Mismatch: <strong style='color:#e67e22'>{mismatch}</strong> | "
        f"Error: <strong style='color:#e74c3c'>{error}</strong></p>"
    )

    detail_html = ""
    for sc in result.schema_comparisons:
        if sc.status == "OK":
            detail_html += (
                f"<tr><td>{sc.table_name}</td><td>{_badge('OK')}</td>"
                f"<td colspan='2' style='color:#888;font-size:12px'>All columns match</td></tr>"
            )
        else:
            issues = []
            for col in sc.missing_in_starrocks:
                issues.append(f"<span style='color:#e74c3c'>Missing in SR: {col}</span>")
            for col in sc.missing_in_snowflake:
                issues.append(f"<span style='color:#f39c12'>Extra in SR: {col}</span>")
            for col, (sf_t, sr_t) in sc.type_mismatches.items():
                issues.append(f"<span style='color:#e67e22'>Type drift [{col}]: SF={sf_t} / SR={sr_t}</span>")
            if sc.error:
                issues.append(f"<span style='color:#e74c3c'>Error: {sc.error}</span>")
            detail_html += (
                f"<tr>"
                f"<td>{sc.table_name}</td>"
                f"<td>{_badge(sc.status)}</td>"
                f"<td style='font-size:12px'>{len(sc.snowflake_columns)} cols</td>"
                f"<td style='font-size:12px'>{' | '.join(issues)}</td>"
                f"</tr>"
            )

    return f"""
    {summary}
    <div style="max-height:500px;overflow-y:auto">
    <table>
      <thead><tr><th>Table</th><th>Status</th><th>SF Cols</th><th>Issues</th></tr></thead>
      <tbody>{detail_html}</tbody>
    </table>
    </div>
    """


# ── HTML skeleton ─────────────────────────────────────────────────────────────

_CSS = """
* { box-sizing: border-box; margin: 0; padding: 0; }
body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
       background: #f5f6fa; color: #2c3e50; padding: 24px; }
h1   { font-size: 24px; margin-bottom: 4px; }
h2   { font-size: 18px; margin: 24px 0 8px; color: #2980b9; border-bottom: 2px solid #2980b9; padding-bottom: 4px; }
h3   { font-size: 14px; margin: 16px 0 6px; text-transform: uppercase; letter-spacing: .5px; color: #7f8c8d; }
p    { font-size: 13px; margin: 6px 0; }
.meta { font-size: 12px; color: #7f8c8d; margin-bottom: 16px; }
.card { background: #fff; border-radius: 8px; box-shadow: 0 1px 4px rgba(0,0,0,.08);
        padding: 20px; margin-bottom: 20px; }
.summary-grid { display: flex; gap: 12px; margin-bottom: 20px; flex-wrap: wrap; }
.stat { background: #fff; border-radius: 8px; padding: 16px 24px; text-align: center;
        box-shadow: 0 1px 4px rgba(0,0,0,.08); min-width: 140px; }
.stat .num { font-size: 28px; font-weight: 700; }
.stat .lbl { font-size: 12px; color: #7f8c8d; margin-top: 2px; }
table { width: 100%; border-collapse: collapse; font-size: 13px; }
th    { background: #2980b9; color: #fff; padding: 8px 10px; text-align: left; font-weight: 600; position: sticky; top: 0; }
td    { padding: 7px 10px; border-bottom: 1px solid #ecf0f1; }
tr:hover td { background: #f0f7ff; }
"""


def generate_html(results: list[ValidationResult], output_path: str) -> str:
    """
    Write an HTML report to *output_path* and return the path string.
    """
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # ── Summary stats ──────────────────────────────────────────────────────
    total_schemas = len(results)
    all_rc = [r for res in results for r in res.row_counts]
    all_sc = [s for res in results for s in res.schema_comparisons]

    total_tables = sum(
        len(res.table_existence.snowflake_tables) if res.table_existence else 0
        for res in results
    )
    missing_tables = sum(
        len(res.table_existence.missing_in_starrocks) if res.table_existence else 0
        for res in results
    )
    rc_ok = sum(1 for r in all_rc if r.status == "OK")
    rc_warn = sum(1 for r in all_rc if r.status in ("WARNING", "ERROR"))
    schema_ok = sum(1 for s in all_sc if s.status == "OK")
    schema_drift = sum(1 for s in all_sc if s.status != "OK")

    summary_html = f"""
    <div class="summary-grid">
      <div class="stat">
        <div class="num">{total_schemas}</div>
        <div class="lbl">Schemas Validated</div>
      </div>
      <div class="stat">
        <div class="num">{total_tables}</div>
        <div class="lbl">Total Tables (SF)</div>
      </div>
      <div class="stat">
        <div class="num" style="color:#e74c3c">{missing_tables}</div>
        <div class="lbl">Missing in StarRocks</div>
      </div>
      <div class="stat">
        <div class="num" style="color:#{'2ecc71' if rc_warn == 0 else 'f39c12'}">{rc_ok}/{len(all_rc)}</div>
        <div class="lbl">Row Counts OK</div>
      </div>
      <div class="stat">
        <div class="num" style="color:#{'2ecc71' if schema_drift == 0 else 'e67e22'}">{schema_ok}/{len(all_sc)}</div>
        <div class="lbl">Schemas OK</div>
      </div>
    </div>
    """

    # ── Per-mapping sections ───────────────────────────────────────────────
    body_sections = ""
    for res in results:
        body_sections += f"""
        <div class="card">
          <h2>{res.mapping_label} &nbsp; {_badge(res.overall_status)}</h2>
          <p class="meta">
            Snowflake: <strong>{res.snowflake_account}</strong> →
            <strong>{res.snowflake_db}.{res.snowflake_schema}</strong>
            &nbsp;|&nbsp;
            StarRocks namespace: <strong>{res.starrocks_namespace or 'N/A'}</strong>
          </p>

          {''.join(f'<p style="color:#e74c3c">⚠ {e}</p>' for e in res.errors)}

          <h3>Table Existence</h3>
          {_section_table_existence(res)}

          <h3>Row Count Comparison</h3>
          {_section_row_counts(res)}

          <h3>Schema Comparison</h3>
          {_section_schema(res)}
        </div>
        """

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Supermetal Migration Validation — {timestamp}</title>
  <style>{_CSS}</style>
</head>
<body>
  <h1>Supermetal Migration Validation Report</h1>
  <p class="meta">Generated: {timestamp} &nbsp;|&nbsp; Snowflake → Iceberg (StarRocks/CelerData)</p>

  {summary_html}
  {body_sections}
</body>
</html>
"""

    Path(output_path).write_text(html, encoding="utf-8")
    return output_path
