"""
evolve_migrated_views_dag — schema-evolution sync for Iceberg-backed Snowflake views.

Runs `evolve_migrated_views.py` every 2 hours. For every view registered in
SNOWFLAKE_MANAGER.DATA_ENGG_JOBS.SUPERMETAL_MIGRATED_VIEWS it picks up any new
source columns that have appeared in the underlying Iceberg table and appends
them to the view definition (existing column expressions and masking policies are
preserved — see evolve_migrated_views.py for the guarantees).

First-run pilot:
  The very first scheduled run is intentionally scoped to a single view
  (USER_DETAIL) so the evolution can be eyeballed before the job is trusted to
  scan all registered views. This is gated by the Airflow Variable
  `evolve_migrated_views_first_run` (default "true"). After the first run the flag
  is flipped to "false" and every subsequent run performs a full scan.
  To re-pilot, set the Variable back to "true".
"""

from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

# Repo location on the Airflow worker. Override with the SUPERMETAL_REPO_DIR
# Airflow Variable / env var if the checkout lives elsewhere.
REPO_DIR = Variable.get(
    "SUPERMETAL_REPO_DIR",
    default_var=os.environ.get(
        "SUPERMETAL_REPO_DIR",
        "/opt/airflow/repos/fivetran_supermetal_migration",
    ),
)
SCRIPT_DIR = os.path.join(REPO_DIR, "supermetal_snowflake_validation")
SCRIPT = os.path.join(SCRIPT_DIR, "evolve_migrated_views.py")

FIRST_RUN_FLAG = "evolve_migrated_views_first_run"
FIRST_RUN_PILOT_VIEW = "USER_DETAIL"

default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def run_evolution(**_context) -> None:
    """Invoke the schema-evolution script; scope to the pilot view on first run."""
    first_run = Variable.get(FIRST_RUN_FLAG, default_var="true").strip().lower() == "true"

    cmd = ["python3", SCRIPT]
    if first_run:
        cmd += ["--view", FIRST_RUN_PILOT_VIEW]
        print(f"[first-run pilot] scoping to view {FIRST_RUN_PILOT_VIEW}")
    else:
        print("[full scan] all registered views")

    print("Running:", " ".join(cmd), "cwd=", SCRIPT_DIR)
    result = subprocess.run(cmd, cwd=SCRIPT_DIR, capture_output=True, text=True)
    print("---- stdout ----\n" + result.stdout)
    if result.stderr:
        print("---- stderr ----\n" + result.stderr)

    if result.returncode != 0:
        # Do NOT flip the first-run flag on failure — keep piloting until it passes.
        raise RuntimeError(f"evolve_migrated_views.py exited {result.returncode}")

    if first_run:
        Variable.set(FIRST_RUN_FLAG, "false")
        print(f"First-run pilot succeeded; {FIRST_RUN_FLAG} flipped to 'false' — "
              "subsequent runs will scan all views.")


with DAG(
    dag_id="evolve_migrated_views",
    description="Add newly-appeared Iceberg source columns to migrated Snowflake views",
    default_args=default_args,
    schedule_interval="0 */2 * * *",  # every 2 hours
    start_date=datetime(2026, 7, 17),
    catchup=False,
    max_active_runs=1,
    tags=["supermetal", "iceberg", "schema-evolution"],
) as dag:
    PythonOperator(
        task_id="evolve_migrated_views",
        python_callable=run_evolution,
    )
