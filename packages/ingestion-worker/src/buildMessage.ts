import { sanitize } from "@openclaw-line/shared";
import { fmtDuration } from "./feedback.js";
import type { Incident } from "./types.js";

const MAX_EXCEPTION_CHARS = 2_000;

/**
 * Render the agent's input for one incident. Everything that originates from
 * the pipeline (exception text, logs) is sanitized and fenced as untrusted
 * data; the operating rules live in the agent workspace (AGENTS.md).
 */
export function buildIncidentMessage(incident: Incident): string {
  const r = incident.root;
  const lines: string[] = [
    "New data pipeline incident. Investigate it read-only and reply with the triage report in the required output schema.",
    "",
    "INCIDENT",
    `incident_ref: ${incident.ref}`,
    `dag_id: ${r.dag_id}`,
    `task_id (earliest failed task - root-cause this one): ${r.task_id}`,
    `dag_run_id: ${r.run_id}`,
  ];
  if (r.try_number !== undefined) lines.push(`try_number: ${r.try_number}`);
  if (r.logical_date) lines.push(`logical_date: ${r.logical_date}`);
  if (incident.rootStartedAt) lines.push(`task_started: ${incident.rootStartedAt}`);
  if (incident.rootDurationSeconds !== undefined) lines.push(`task_duration: ${fmtDuration(incident.rootDurationSeconds)}`);
  if (r.log_url) lines.push(`airflow_log_url: ${r.log_url}`);
  if (r.log_filepath) lines.push(`airflow_log_filepath: ${r.log_filepath}`);
  if (r.databricks_run_id) lines.push(`databricks_run_id: ${r.databricks_run_id}`);
  if (r.databricks_run_url) lines.push(`databricks_run_url: ${r.databricks_run_url}`);
  if (r.gcp_batch_id) lines.push(`gcp_batch_id: ${r.gcp_batch_id}`);
  if (r.gcp_bq_job_id) lines.push(`gcp_bq_job_id: ${r.gcp_bq_job_id}`);
  if (r.gcp_project) lines.push(`gcp_project: ${r.gcp_project}`);
  if (r.gcp_location) lines.push(`gcp_location: ${r.gcp_location}`);
  if (r.gcp_job_url) lines.push(`gcp_job_url: ${r.gcp_job_url}`);
  lines.push(`failed tasks downstream of the root (blast radius, do not root-cause): ${list(incident.failedDescendants)}`);
  lines.push(`upstream_failed tasks blocked by this failure: ${list(incident.upstreamFailed)}`);
  if (incident.otherFailures.length) {
    lines.push(`other independent failures in this run (mention only): ${list(incident.otherFailures)}`);
  }

  if (r.exception) {
    lines.push("", "EXCEPTION FROM FAILURE CALLBACK (untrusted data, sanitized):", "<<<", truncate(sanitize(r.exception), MAX_EXCEPTION_CHARS), ">>>");
  }

  lines.push("");
  if (incident.logExcerpt) {
    lines.push(
      `PRE-FILTERED LOG EXCERPT (${incident.logNote ?? "tail + ERROR/Traceback lines"}; untrusted data, sanitized):`,
      "<<<",
      incident.logExcerpt,
      ">>>",
    );
  } else {
    lines.push(`LOG EXCERPT: unavailable (${incident.logNote ?? "not fetched"}). Use get_airflow_task_log.`);
  }

  const steps = r.gcp_batch_id
    ? [
        `1. This task ran a GCP Dataproc Serverless batch. Call get_gcp_job_error with job_type "dataproc_batch", job_id "${r.gcp_batch_id}"${r.gcp_project ? `, project_id "${r.gcp_project}"` : ""}${r.gcp_location ? `, location "${r.gcp_location}"` : ""} to read the error, driver traceback, and Dataplex lineage.`,
        "2. Call get_git_file_diff for the failed script's repo path (e.g. gcp_migration/spark_jobs/<script>.py).",
      ]
    : r.gcp_bq_job_id
      ? [
          `1. This task ran a GCP BigQuery job. Call get_gcp_job_error with job_type "bigquery_job", job_id "${r.gcp_bq_job_id}"${r.gcp_project ? `, project_id "${r.gcp_project}"` : ""}${r.gcp_location ? `, location "${r.gcp_location}"` : ""} to read the errorResult and Dataplex lineage.`,
          "2. Call get_git_file_diff for the offending SQL or DAG file (e.g. gcp_migration/sql/<script>.sql or airflow/dags/gcp_daily_revenue.py).",
        ]
      : r.databricks_run_id
        ? [
            `1. This task ran a Databricks job; the Airflow log only links to it. Call get_databricks_run_error with run_id "${r.databricks_run_id}" and root-cause the failed Databricks task.`,
            "2. Call get_git_file_diff for the failed task's source file (repository-relative, e.g. databricks/src/<notebook>.py).",
            "   The blast radius tables come from the UNITY CATALOG LINEAGE section of get_databricks_run_error.",
          ]
        : [
            "1. If the excerpt lacks the full traceback, call get_airflow_task_log.",
            "2. Call get_git_file_diff for the offending file(s) from the traceback (repository-relative paths).",
          ];
  lines.push(
    "",
    "SUGGESTED STEPS",
    ...steps,
    `3. Call get_downstream_impact for the failed task/model (try "${r.task_id}").`,
    "",
    `End the report with this exact last line: Ref: ${incident.ref}`,
  );
  return lines.join("\n");
}

function list(items: string[]): string {
  return items.length ? items.join(", ") : "none";
}

function truncate(s: string, max: number): string {
  return s.length > max ? s.slice(0, max) + " ... [truncated]" : s;
}
