"""Airflow failure callback that hands failed tasks to the OpenClaw ingestion worker.

Usage in a DAG::

    from openclaw_callback import notify_openclaw

    default_args = {"on_failure_callback": notify_openclaw}

Environment:
    OPENCLAW_INGEST_URL      e.g. http://ingestion-worker:8080/v1/airflow/failure
    OPENCLAW_WEBHOOK_SECRET  shared HMAC secret (same as the worker's WEBHOOK_SECRET)

The callback never raises: a broken notifier must not mask the original task failure.
Only stdlib is used so it works in any Airflow image.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import time
import urllib.request
from typing import Any

log = logging.getLogger(__name__)

TIMEOUT_S = 5
MAX_EXCEPTION_CHARS = 2000


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _databricks_run(context: dict[str, Any], ti: Any) -> dict[str, str]:
    """Databricks operators push run_id / run_page_url to XCom before waiting on the run.

    The Airflow log only links to the run, so the investigator needs the id to read
    the Databricks task error itself.
    """
    if not type(context.get("task")).__name__.startswith("Databricks") or not hasattr(ti, "xcom_pull"):
        return {}
    try:
        run_id = ti.xcom_pull(task_ids=ti.task_id, key="run_id")
        run_url = ti.xcom_pull(task_ids=ti.task_id, key="run_page_url")
    except Exception:  # noqa: BLE001 - optional enrichment only
        log.warning("Could not read the Databricks run id from XCom", exc_info=True)
        return {}
    out = {}
    if run_id is not None:
        out["databricks_run_id"] = str(run_id)
    if run_url:
        out["databricks_run_url"] = str(run_url)
    return out


def _gcp_run(context: dict[str, Any], ti: Any) -> dict[str, str]:
    """Dataproc Serverless and BigQuery operators expose batch_id / job_id via XCom or task attrs.

    Forward them so the OpenClaw investigator can fetch the GCP job error, driver traceback,
    and Dataplex lineage via `get_gcp_job_error`.
    """
    task = context.get("task")
    cls_name = type(task).__name__
    if not (cls_name.startswith("Dataproc") or cls_name.startswith("BigQuery")):
        return {}
    out: dict[str, str] = {}
    project = getattr(task, "project_id", None) or os.environ.get("GCP_LAKEHOUSE_PROJECT") or os.environ.get("GOOGLE_CLOUD_PROJECT")
    location = getattr(task, "region", None) or getattr(task, "location", None) or os.environ.get("GCP_LAKEHOUSE_REGION")
    if project:
        out["gcp_project"] = str(project)
    if location:
        out["gcp_location"] = str(location)
    try:
        if cls_name.startswith("Dataproc"):
            batch_id = (ti.xcom_pull(task_ids=ti.task_id, key="batch_id") if hasattr(ti, "xcom_pull") else None) or getattr(task, "batch_id", None)
            if batch_id:
                out["gcp_batch_id"] = str(batch_id)
                if project and location:
                    out["gcp_job_url"] = f"https://console.cloud.google.com/dataproc/batches/{location}/{batch_id}/monitoring?project={project}"
        elif cls_name.startswith("BigQuery"):
            job_id = None
            if hasattr(ti, "xcom_pull"):
                job_id = ti.xcom_pull(task_ids=ti.task_id, key="job_id") or ti.xcom_pull(task_ids=ti.task_id, key="return_value")
            if not job_id:
                job_id = getattr(task, "job_id", None)
            if isinstance(job_id, str) and job_id:
                out["gcp_bq_job_id"] = job_id
                if project and location:
                    out["gcp_job_url"] = f"https://console.cloud.google.com/bigquery?project={project}&j=bq:{location}:{job_id}&page=queryresults"
    except Exception:  # noqa: BLE001 - optional enrichment only
        log.warning("Could not read GCP job/batch id from XCom", exc_info=True)
    return out


def _log_filepath(ti: Any, dag_id: Any, run_id: Any) -> str | None:
    """Task log file on the Airflow worker (spec field). Airflow 3 dropped ti.log_filepath,
    so build it from the default log_filename_template under the base log folder."""
    existing = getattr(ti, "log_filepath", None)
    if isinstance(existing, str) and existing:
        return existing
    task_id, try_number = getattr(ti, "task_id", None), getattr(ti, "try_number", None)
    if not (dag_id and run_id and task_id and try_number):
        return None
    base = os.environ.get("AIRFLOW__LOGGING__BASE_LOG_FOLDER") or os.path.join(os.environ.get("AIRFLOW_HOME", "/opt/airflow"), "logs")
    map_index = getattr(ti, "map_index", -1)
    mapped = f"map_index={map_index}/" if isinstance(map_index, int) and map_index >= 0 else ""
    return f"{base}/dag_id={dag_id}/run_id={run_id}/task_id={task_id}/{mapped}attempt={try_number}.log"


def build_payload(context: dict[str, Any]) -> dict[str, Any]:
    ti = context.get("ti") or context.get("task_instance")
    dag_run = context.get("dag_run")
    exception = context.get("exception")
    dag_id = getattr(ti, "dag_id", None) or getattr(context.get("dag"), "dag_id", None)
    run_id = getattr(dag_run, "run_id", None) or context.get("run_id")
    return {
        **_databricks_run(context, ti),
        **_gcp_run(context, ti),
        "dag_id": dag_id,
        "task_id": getattr(ti, "task_id", None),
        "run_id": run_id,
        "try_number": getattr(ti, "try_number", None),
        "logical_date": _iso(context.get("logical_date") or getattr(dag_run, "logical_date", None)),
        "log_url": getattr(ti, "log_url", None),
        "log_filepath": _log_filepath(ti, dag_id, run_id),
        "exception": (f"{type(exception).__name__}: {exception}"[:MAX_EXCEPTION_CHARS] if exception else None),
    }


def sign(secret: str, timestamp: str, body: bytes) -> str:
    digest = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def notify_openclaw(context: dict[str, Any]) -> None:
    """`on_failure_callback` entry point."""
    try:
        url = os.environ.get("OPENCLAW_INGEST_URL")
        secret = os.environ.get("OPENCLAW_WEBHOOK_SECRET")
        if not url or not secret:
            log.warning("OpenClaw notifier disabled: OPENCLAW_INGEST_URL / OPENCLAW_WEBHOOK_SECRET not set")
            return
        payload = build_payload(context)
        body = json.dumps(payload, default=str).encode()
        timestamp = str(int(time.time()))
        request = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "X-OpenClaw-Timestamp": timestamp,
                "X-OpenClaw-Signature": sign(secret, timestamp, body),
            },
        )
        with urllib.request.urlopen(request, timeout=TIMEOUT_S) as response:  # noqa: S310 (URL from trusted env)
            log.info("OpenClaw notified for %s/%s (HTTP %s)", payload["dag_id"], payload["task_id"], response.status)
    except Exception:  # noqa: BLE001 - must never fail the task's failure handling
        log.exception("Failed to notify OpenClaw ingestion worker")
