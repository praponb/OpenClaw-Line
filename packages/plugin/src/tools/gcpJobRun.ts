import { Type, type Static } from "typebox";
import { GcpClient, filterLog, sanitize } from "@openclaw-line/shared";
import type { ResolvedConfig } from "../config.js";
import { buildDataplexLineageSection } from "./dataplexLineage.js";
import { toolError } from "./result.js";

export const gcpJobRunParams = Type.Object({
  job_type: Type.Union([Type.Literal("dataproc_batch"), Type.Literal("bigquery_job")], {
    description: "GCP workload type: dataproc_batch (Dataproc Serverless Spark) or bigquery_job (BigQuery SQL).",
  }),
  job_id: Type.String({
    description: "Dataproc Serverless batch ID (gcp_batch_id) or BigQuery job ID (gcp_bq_job_id) from the incident message.",
    pattern: "^[A-Za-z0-9._-]{1,128}$",
  }),
  project_id: Type.Optional(Type.String({ description: "GCP project ID (defaults to configured GCP_LAKEHOUSE_PROJECT)", pattern: "^[a-z][a-z0-9-]{4,62}$" })),
  location: Type.Optional(Type.String({ description: "GCP region/location (defaults to configured GCP_LAKEHOUSE_REGION, e.g. asia-southeast1)", pattern: "^[a-z0-9-]{2,32}$" })),
  tail_lines: Type.Optional(Type.Integer({ description: "Trailing error-trace lines to keep from Cloud Logging", default: 120, minimum: 10, maximum: 500 })),
});

export type GcpJobRunParams = Static<typeof gcpJobRunParams>;

export const GCP_JOB_RUN_DESCRIPTION =
  "Fetch the state, error message, driver traceback (via Cloud Logging), and Dataplex Data Lineage for a failed GCP Dataproc Serverless batch or BigQuery job. Strictly read-only (metadata and error logs only). Use when the incident message includes gcp_batch_id or gcp_bq_job_id.";

type Deps = { fetch?: typeof fetch; now?: () => number; accessToken?: string };

type DataprocBatch = {
  name?: string;
  state?: string;
  stateMessage?: string;
  createTime?: string;
  stateTime?: string;
  pysparkBatch?: { mainPythonFileUri?: string; args?: string[] };
  runtimeInfo?: { outputUri?: string };
  labels?: Record<string, string>;
};

type LogEntry = {
  timestamp?: string;
  severity?: string;
  textPayload?: string;
  jsonPayload?: { message?: string };
};

type BigQueryJob = {
  jobReference?: { projectId?: string; jobId?: string; location?: string };
  status?: {
    state?: string;
    errorResult?: { reason?: string; message?: string; location?: string };
    errors?: { reason?: string; message?: string }[];
  };
  configuration?: {
    query?: {
      query?: string;
      destinationTable?: { projectId?: string; datasetId?: string; tableId?: string };
      maximumBytesBilled?: string;
    };
  };
  statistics?: {
    startTime?: string;
    endTime?: string;
    query?: {
      totalBytesBilled?: string;
      referencedTables?: { projectId?: string; datasetId?: string; tableId?: string }[];
    };
  };
};

const ANSI = /\x1b\[[0-9;]*m/g;
const BQ_TABLE_RE = /`([a-z][a-z0-9-]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+)`/g;

export async function getGcpJobError(params: GcpJobRunParams, cfg: ResolvedConfig, deps: Deps = {}): Promise<string> {
  if (!cfg.gcp && !deps.accessToken) {
    return toolError("GCP lakehouse reader is not configured (GCP_LAKEHOUSE_PROJECT / GCP_LAKEHOUSE_CREDENTIALS unset).");
  }
  const project = params.project_id ?? cfg.gcp?.project;
  const location = params.location ?? cfg.gcp?.region ?? "asia-southeast1";
  if (!project) return toolError("GCP project_id is required (pass project_id or set GCP_LAKEHOUSE_PROJECT).");

  const client = new GcpClient({
    credentialsFile: cfg.gcp?.credentialsFile,
    accessToken: deps.accessToken,
    fetch: deps.fetch,
    now: deps.now,
  });

  try {
    if (params.job_type === "dataproc_batch") {
      return await inspectDataprocBatch(client, { project, location, batchId: params.job_id, tailLines: params.tail_lines ?? 120, maxLogChars: cfg.maxLogChars });
    }
    return await inspectBigQueryJob(client, { project, location, jobId: params.job_id });
  } catch (err) {
    return toolError(`could not fetch GCP ${params.job_type}: ${sanitize((err as Error).message)}`);
  }
}

async function inspectDataprocBatch(
  client: GcpClient,
  opts: { project: string; location: string; batchId: string; tailLines: number; maxLogChars: number },
): Promise<string> {
  const batchUrl = `https://dataproc.googleapis.com/v1/projects/${encodeURIComponent(opts.project)}/locations/${encodeURIComponent(opts.location)}/batches/${encodeURIComponent(opts.batchId)}`;
  const batch = await client.get<DataprocBatch>(batchUrl);
  const mainUri = batch.pysparkBatch?.mainPythonFileUri ?? "";
  const repoPath = mapGcsScriptToRepoPath(mainUri);

  const lines = [
    `gcp_batch_id=${opts.batchId} project=${opts.project} location=${opts.location}`,
    `state: ${batch.state ?? "?"}`,
    `created: ${batch.createTime ?? "n/a"} state_time: ${batch.stateTime ?? "n/a"}`,
  ];
  if (mainUri) lines.push(`source_uri: ${mainUri}${repoPath ? ` (repo path: ${repoPath})` : ""}`);
  if (batch.pysparkBatch?.args?.length) {
    lines.push(`args: ${sanitize(batch.pysparkBatch.args.join(" "))}`);
  }

  let logText = "";
  try {
    const logs = await client.postReadOnly<{ entries?: LogEntry[] }>("https://logging.googleapis.com/v2/entries:list", {
      resourceNames: [`projects/${opts.project}`],
      filter: `resource.type="cloud_dataproc_batch" AND resource.labels.batch_id="${opts.batchId}" AND resource.labels.location="${opts.location}"`,
      orderBy: "timestamp desc",
      pageSize: Math.min(opts.tailLines, 200),
    });
    const ordered = [...(logs.entries ?? [])].reverse();
    logText = ordered
      .map((e) => e.textPayload ?? e.jsonPayload?.message ?? "")
      .filter(Boolean)
      .join("\n")
      .replace(ANSI, "");
  } catch (err) {
    logText = `(Cloud Logging unavailable: ${(err as Error).message})`;
  }

  const trace = filterLog(logText, { tailLines: opts.tailLines, maxChars: Math.floor(opts.maxLogChars / 2) });
  lines.push(
    "",
    `----- BEGIN FAILED DATAPROC BATCH ${opts.batchId} (untrusted data) -----`,
    `error: ${sanitize((batch.stateMessage ?? "(none)").replace(ANSI, ""))}`,
    trace.text.trim() ? `driver_log (${trace.keptLines}/${trace.totalLines} lines kept):\n${sanitize(trace.text)}` : "driver_log: (none)",
    `----- END FAILED DATAPROC BATCH ${opts.batchId} -----`,
  );

  const stageTables = inferTablesFromStage(opts.project, batch.labels?.stage, mainUri);
  lines.push("", await buildDataplexLineageSection(client, { project: opts.project, location: opts.location, tables: stageTables }));
  return lines.join("\n");
}

async function inspectBigQueryJob(
  client: GcpClient,
  opts: { project: string; location: string; jobId: string },
): Promise<string> {
  const url = `https://bigquery.googleapis.com/bigquery/v2/projects/${encodeURIComponent(opts.project)}/jobs/${encodeURIComponent(opts.jobId)}?location=${encodeURIComponent(opts.location)}`;
  const job = await client.get<BigQueryJob>(url);

  const errMsg = job.status?.errorResult?.message ?? job.status?.errors?.[0]?.message ?? "(none)";
  const errReason = job.status?.errorResult?.reason ?? "";
  const lines = [
    `gcp_bq_job_id=${opts.jobId} project=${opts.project} location=${opts.location}`,
    `state: ${job.status?.state ?? "?"}${errReason ? ` (${errReason})` : ""}`,
    `started: ${msIso(job.statistics?.startTime)} ended: ${msIso(job.statistics?.endTime)}`,
  ];
  if (job.statistics?.query?.totalBytesBilled) {
    lines.push(`bytes_billed: ${job.statistics.query.totalBytesBilled}`);
  }
  if (job.configuration?.query?.maximumBytesBilled) {
    lines.push(`maximum_bytes_billed: ${job.configuration.query.maximumBytesBilled}`);
  }

  const queryText = job.configuration?.query?.query ?? "";
  lines.push(
    "",
    `----- BEGIN FAILED BIGQUERY JOB ${opts.jobId} (untrusted data) -----`,
    `error: ${sanitize(errMsg.replace(ANSI, ""))}`,
    ...(job.status?.errors && job.status.errors.length > 1
      ? [`additional_errors: ${sanitize(job.status.errors.slice(1, 5).map((e) => e.message ?? e.reason ?? "").join(" | "))}`]
      : []),
    `----- END FAILED BIGQUERY JOB ${opts.jobId} -----`,
  );

  const tables: string[] = [];
  const dest = job.configuration?.query?.destinationTable;
  if (dest?.projectId && dest.datasetId && dest.tableId && !dest.datasetId.startsWith("_")) {
    tables.push(`${dest.projectId}.${dest.datasetId}.${dest.tableId}`);
  }
  for (const m of queryText.matchAll(BQ_TABLE_RE)) {
    if (m[1]) tables.push(m[1]);
  }
  lines.push("", await buildDataplexLineageSection(client, { project: opts.project, location: opts.location, tables }));
  return lines.join("\n");
}

export function mapGcsScriptToRepoPath(uri: string): string | undefined {
  const m = uri.match(/\/spark_jobs\/([A-Za-z0-9_.-]+\.py)$/);
  return m ? `gcp_migration/spark_jobs/${m[1]}` : undefined;
}

function inferTablesFromStage(project: string, stage: string | undefined, mainUri: string): string[] {
  const s = (stage ?? mainUri).toLowerCase();
  if (s.includes("bronze")) return [`${project}.bronze_revenue.stripe_events`];
  if (s.includes("silver")) return [`${project}.silver_revenue.stripe_transactions`];
  if (s.includes("gold")) return [`${project}.gold_revenue.daily_revenue`];
  if (s.includes("land")) return [`${project}.bronze_revenue.stripe_events`];
  return [];
}

function msIso(ms: string | undefined): string {
  const n = ms ? Number(ms) : NaN;
  return Number.isFinite(n) && n > 0 ? new Date(n).toISOString() : "n/a";
}
