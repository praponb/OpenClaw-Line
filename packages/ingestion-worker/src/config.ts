import { createHmac } from "node:crypto";
import { dirname, join } from "node:path";
import { envBool, envInt, envOptional, envString, type Env } from "@openclaw-line/shared";
import type { AlertsConfig } from "./alerts.js";
import { normalizeTeamDomain, type AccessConfig } from "./cfAccess.js";
import type { PipelineStatusConfig } from "./pipelineStatus.js";
import type { TriggerConfig } from "./pipelineTrigger.js";

export type WorkerConfig = {
  port: number;
  /** Callback-only listener (`/v1/airflow/failure`) for an Airflow on another host. Off unless INGEST_PORT is set. */
  ingestPort?: number;
  webhookSecret: string;
  dedupeWindowMs: number;
  dedupeTtlMs: number;
  airflow?: { baseUrl: string; apiVersion: "v1" | "v2"; username: string; password: string };
  logTailLines: number;
  maxLogChars: number;
  dryRun: boolean;
  incidentDir: string;
  openclaw: {
    gatewayUrl: string;
    hookToken: string;
    agentId: string;
    channel: string;
    to: string;
    accountId?: string;
    model?: string;
    timeoutSeconds: number;
  };
  /** Phase 3: feedback card, LINE webhook and incident log. Off when LINE credentials are missing. */
  feedback?: {
    channelAccessToken: string;
    channelSecret: string;
    lineApiBaseUrl: string;
    /** Public listener for POST /line/webhook (exposed through the Cloudflare tunnel). */
    publicPort: number;
    signingKey: string;
    userSalt: string;
    dbPath: string;
    /** Recorded with each incident; the gateway's agent config decides the model actually used. */
    modelLabel?: string;
    /** Daily `VACUUM INTO` copies of dbPath; keep = number of daily files (0 = off). */
    backup: { dir: string; keep: number };
  };
  /**
   * Public dashboard listener (e.g. dashboard.example.com through the Cloudflare
   * tunnel). Only started when Cloudflare Access verification is fully configured.
   */
  dashboard?: { port: number; access: AccessConfig };
  /** "▶ Run pipeline" on the dashboard: separate Airflow account allowed to create DAG runs. Off unless its password is set. */
  pipelineTrigger?: TriggerConfig;
  /** Model prices in USD per million tokens, for the cost estimate; null = not configured (tokens only). */
  modelPrices: ModelPriceConfig | null;
  /** Prices for the gateway's fallback model (OPENCLAW_FALLBACK_MODEL); calls by that model use these. */
  fallbackPrices: { model: string; prices: ModelPriceConfig } | null;
  /** Healthchecks.io ping URLs (each optional) and the heartbeat interval in seconds. */
  alerts: AlertsConfig & { heartbeatSeconds: number };
  /** Retention: days to keep incident report text (0 = keep forever). */
  reportRetentionDays: number;
  /** MTTR: how often to check Airflow for a later successful run of open incidents (seconds; 0 = off). */
  resolutionPollSeconds: number;
  /** "Test LINE" button: max test pushes per Bangkok day (each uses LINE push quota). */
  dashboardTestDailyLimit: number;
  /** Databricks job status on the dashboard (read-only service principal). Off unless all four are set. */
  databricks?: PipelineStatusConfig;
  /** Airflow-backed GCP lakehouse DAG status on the dashboard. Takes precedence when configured. */
  gcpPipeline?: { dagId: string; publicBaseUrl?: string };
};

type ModelPriceConfig = { input: number; output: number; cacheRead: number; cacheWrite: number };

export function loadConfig(env: Env = process.env): WorkerConfig {
  const dryRun = envBool(env, "DRY_RUN");
  const airflowUrl = envOptional(env, "AIRFLOW_BASE_URL");
  return {
    port: envInt(env, "PORT", 8080),
    ingestPort: envOptional(env, "INGEST_PORT") === undefined ? undefined : envInt(env, "INGEST_PORT", 8094),
    webhookSecret: envString(env, "WEBHOOK_SECRET"),
    dedupeWindowMs: envInt(env, "DEDUPE_WINDOW_S", 60) * 1000,
    dedupeTtlMs: envInt(env, "DEDUPE_TTL_S", 6 * 3600) * 1000,
    airflow: airflowUrl
      ? {
          baseUrl: airflowUrl,
          apiVersion: envString(env, "AIRFLOW_API_VERSION", "v2") === "v1" ? "v1" : "v2",
          username: envString(env, "AIRFLOW_USERNAME"),
          password: envString(env, "AIRFLOW_PASSWORD"),
        }
      : undefined,
    logTailLines: envInt(env, "LOG_TAIL_LINES", 300),
    maxLogChars: envInt(env, "INITIAL_LOG_MAX_CHARS", 12_000),
    dryRun,
    incidentDir: envString(env, "INCIDENT_DIR", "./incidents"),
    openclaw: {
      gatewayUrl: envString(env, "OPENCLAW_GATEWAY_URL", "http://127.0.0.1:18789"),
      hookToken: dryRun ? envString(env, "OPENCLAW_HOOK_TOKEN", "") : envString(env, "OPENCLAW_HOOK_TOKEN"),
      agentId: envString(env, "OPENCLAW_AGENT_ID", "pipeline-investigator"),
      channel: envString(env, "DELIVERY_CHANNEL", "line"),
      to: dryRun ? envString(env, "LINE_TARGET_ID", "") : envString(env, "LINE_TARGET_ID"),
      accountId: envOptional(env, "LINE_ACCOUNT_ID"),
      model: envOptional(env, "OPENCLAW_MODEL"),
      timeoutSeconds: envInt(env, "OPENCLAW_TIMEOUT_S", 300),
    },
    feedback: loadFeedbackConfig(env),
    dashboard: loadDashboardConfig(env),
    databricks: loadDatabricksConfig(env),
    gcpPipeline:
      airflowUrl && (envOptional(env, "DASHBOARD_PIPELINE_DAG") || envOptional(env, "GCP_LAKEHOUSE_PROJECT"))
        ? {
            dagId: envString(env, "DASHBOARD_PIPELINE_DAG", "gcp_daily_revenue"),
            publicBaseUrl: envOptional(env, "DASHBOARD_AIRFLOW_PUBLIC_URL") ?? envOptional(env, "PROD_AIRFLOW_PUBLIC_URL") ?? envOptional(env, "AIRFLOW_PUBLIC_URL"),
          }
        : undefined,
    dashboardTestDailyLimit: envInt(env, "DASHBOARD_TEST_DAILY_LIMIT", 10),
    resolutionPollSeconds: envInt(env, "RESOLUTION_POLL_S", 300),
    reportRetentionDays: envInt(env, "REPORT_RETENTION_DAYS", 180),
    modelPrices: loadModelPrices(env, "MODEL_PRICE"),
    fallbackPrices: loadFallbackPrices(env),
    alerts: {
      heartbeatUrl: pingUrl(env, "HEALTHCHECK_URL"),
      lineUrl: pingUrl(env, "HEALTHCHECK_LINE_URL"),
      heartbeatSeconds: envInt(env, "HEALTHCHECK_INTERVAL_S", 300),
    },
    pipelineTrigger:
      airflowUrl && envOptional(env, "AIRFLOW_TRIGGER_PASSWORD")
        ? {
            baseUrl: airflowUrl,
            username: envString(env, "AIRFLOW_TRIGGER_USERNAME", "dashboard"),
            password: envString(env, "AIRFLOW_TRIGGER_PASSWORD"),
            dagId: envString(env, "DASHBOARD_TRIGGER_DAG", envOptional(env, "GCP_LAKEHOUSE_PROJECT") ? "gcp_daily_revenue" : "databricks_daily_revenue"),
            dailyLimit: envInt(env, "DASHBOARD_TRIGGER_DAILY_LIMIT", 20),
          }
        : undefined,
  };
}

function pingUrl(env: Env, name: string): string | undefined {
  const v = envOptional(env, name);
  if (v !== undefined && !/^https:\/\/[^\s]+$/.test(v)) throw new Error(`${name} must be an https:// ping URL`);
  return v;
}

function loadFallbackPrices(env: Env): WorkerConfig["fallbackPrices"] {
  const model = envOptional(env, "OPENCLAW_FALLBACK_MODEL");
  const prices = loadModelPrices(env, "FALLBACK_MODEL_PRICE");
  return model && prices ? { model, prices } : null;
}

function loadModelPrices(env: Env, prefix: string): ModelPriceConfig | null {
  const num = (name: string) => {
    const v = envOptional(env, name);
    if (v === undefined) return undefined;
    const n = Number(v);
    if (!Number.isFinite(n) || n < 0) throw new Error(`${name} must be a non-negative number (USD per million tokens), got "${v}"`);
    return n;
  };
  const input = num(`${prefix}_INPUT_PER_MTOK`);
  const output = num(`${prefix}_OUTPUT_PER_MTOK`);
  if (input === undefined || output === undefined) return null;
  // Cache reads default to the input price (conservative) unless set.
  return { input, output, cacheRead: num(`${prefix}_CACHE_READ_PER_MTOK`) ?? input, cacheWrite: num(`${prefix}_CACHE_WRITE_PER_MTOK`) ?? input };
}

function loadDatabricksConfig(env: Env): WorkerConfig["databricks"] {
  const host = envOptional(env, "DATABRICKS_HOST");
  const clientId = envOptional(env, "DATABRICKS_CLIENT_ID");
  const clientSecret = envOptional(env, "DATABRICKS_CLIENT_SECRET");
  const jobId = envOptional(env, "DATABRICKS_JOB_ID");
  return host && clientId && clientSecret && jobId && /^\d+$/.test(jobId) ? { host, clientId, clientSecret, jobId } : undefined;
}

function loadDashboardConfig(env: Env): WorkerConfig["dashboard"] {
  const teamDomain = envOptional(env, "CF_ACCESS_TEAM_DOMAIN");
  const aud = envOptional(env, "CF_ACCESS_AUD");
  const allowedEmails = (envOptional(env, "DASHBOARD_ALLOWED_EMAILS") ?? "")
    .split(",")
    .map((e) => e.trim().toLowerCase())
    .filter(Boolean);
  // Fail closed: no public listener unless every check can be enforced.
  if (!teamDomain || !aud || !allowedEmails.length) return undefined;
  return { port: envInt(env, "DASHBOARD_PORT", 8092), access: { teamDomain: normalizeTeamDomain(teamDomain), aud, allowedEmails } };
}

function loadFeedbackConfig(env: Env): WorkerConfig["feedback"] {
  const token = envOptional(env, "LINE_CHANNEL_ACCESS_TOKEN");
  const secret = envOptional(env, "LINE_CHANNEL_SECRET");
  if (envBool(env, "FEEDBACK_DISABLED") || !token || !secret || token === "unset" || secret === "unset") return undefined;
  // Default the feedback keys from WEBHOOK_SECRET so no extra secrets are required.
  const derive = (label: string) => createHmac("sha256", envString(env, "WEBHOOK_SECRET")).update(label).digest("hex");
  const dbPath = envString(env, "FEEDBACK_DB_PATH", "./data/feedback.db");
  return {
    channelAccessToken: token,
    channelSecret: secret,
    lineApiBaseUrl: envString(env, "LINE_API_BASE_URL", "https://api.line.me"),
    publicPort: envInt(env, "PUBLIC_PORT", 8091),
    signingKey: envOptional(env, "FEEDBACK_SIGNING_KEY") ?? derive("feedback-postback-signing"),
    userSalt: envOptional(env, "FEEDBACK_USER_SALT") ?? derive("feedback-user-salt"),
    dbPath,
    modelLabel: envOptional(env, "OPENCLAW_MODEL_LABEL") ?? envOptional(env, "OPENCLAW_MODEL"),
    backup: { dir: envString(env, "FEEDBACK_BACKUP_DIR", join(dirname(dbPath), "backups")), keep: envInt(env, "FEEDBACK_BACKUP_KEEP", 14) },
  };
}
