import { Type, type Static } from "typebox";
import { envInt, envOptional, envString, type Env } from "@openclaw-line/shared";

/**
 * Plugin config (`plugins.entries.pipeline-investigator.config`).
 * Every field is optional and falls back to an environment variable so that
 * secrets can stay out of the config file.
 */
export const configSchema = Type.Object(
  {
    airflowBaseUrl: Type.Optional(Type.String({ description: "Airflow webserver/API base URL. Env: AIRFLOW_BASE_URL." })),
    airflowApiVersion: Type.Optional(Type.Union([Type.Literal("v1"), Type.Literal("v2")], { description: "v2 for Airflow 3, v1 for Airflow 2. Env: AIRFLOW_API_VERSION." })),
    gitProvider: Type.Optional(Type.Union([Type.Literal("github"), Type.Literal("gitlab"), Type.Literal("local")], { description: "Env: GIT_PROVIDER." })),
    githubRepo: Type.Optional(Type.String({ description: "owner/repo. Env: GITHUB_REPO." })),
    githubApiUrl: Type.Optional(Type.String({ description: "Env: GITHUB_API_URL." })),
    gitlabProject: Type.Optional(Type.String({ description: "Project id or url-encoded path. Env: GITLAB_PROJECT." })),
    gitlabApiUrl: Type.Optional(Type.String({ description: "Env: GITLAB_API_URL." })),
    gitRef: Type.Optional(Type.String({ description: "Branch to inspect. Env: GIT_REF." })),
    gitPathPrefixes: Type.Optional(
      Type.String({ description: "Comma-separated prefixes tried when a path is not in the repository, e.g. airflow/ when DAGs live in airflow/dags/. Env: GIT_PATH_PREFIXES." }),
    ),
    localRepoPath: Type.Optional(Type.String({ description: "Read-only local clone for gitProvider=local. Env: LOCAL_REPO_PATH." })),
    dbtManifestPath: Type.Optional(Type.String({ description: "Path to compiled dbt manifest.json. Env: DBT_MANIFEST_PATH." })),
    lineageMapPath: Type.Optional(Type.String({ description: "Optional Airflow task -> dbt node map. Env: LINEAGE_MAP_PATH." })),
    maxLogChars: Type.Optional(Type.Integer({ minimum: 1000, description: "Env: MAX_LOG_CHARS." })),
    databricksHost: Type.Optional(Type.String({ description: "Databricks workspace URL. Env: DATABRICKS_HOST." })),
    databricksLineageCatalogs: Type.Optional(
      Type.String({ description: "Comma-separated Unity Catalog catalogs for lineage; default: the run's \"catalog\" job parameter. Env: DATABRICKS_LINEAGE_CATALOGS." }),
    ),
    gcpProject: Type.Optional(Type.String({ description: "GCP lakehouse project ID for get_gcp_job_error. Env: GCP_LAKEHOUSE_PROJECT or GOOGLE_CLOUD_PROJECT." })),
    gcpRegion: Type.Optional(Type.String({ description: "GCP lakehouse region (e.g. asia-southeast1). Env: GCP_LAKEHOUSE_REGION." })),
  },
  { additionalProperties: false },
);

export type PluginConfig = Static<typeof configSchema>;

export type ResolvedConfig = {
  airflow: { baseUrl: string; apiVersion: "v1" | "v2"; username: string; password: string } | undefined;
  git:
    | { provider: "github"; repo: string; apiUrl: string; token: string | undefined; ref: string | undefined }
    | { provider: "gitlab"; project: string; apiUrl: string; token: string | undefined; ref: string | undefined }
    | { provider: "local"; repoPath: string; ref: string | undefined }
    | undefined;
  /** Tried in order when the requested path is not in the repository. */
  gitPathPrefixes: string[];
  dbtManifestPath: string | undefined;
  lineageMapPath: string | undefined;
  maxLogChars: number;
  /** Read-only service principal (CAN_VIEW on the job) for get_databricks_run_error. */
  databricks: { host: string; clientId: string; clientSecret: string; lineageCatalogs: string[] } | undefined;
  /** Read-only GCP metadata/logging reader for get_gcp_job_error (Dataproc Serverless + BigQuery + Dataplex). */
  gcp: { project: string; region: string; credentialsFile: string | undefined } | undefined;
};

/** Credentials are only ever read from the environment. */
export function resolveConfig(cfg: PluginConfig = {}, env: Env = process.env): ResolvedConfig {
  const airflowBaseUrl = cfg.airflowBaseUrl ?? envOptional(env, "AIRFLOW_BASE_URL");
  const apiVersion = (cfg.airflowApiVersion ?? envOptional(env, "AIRFLOW_API_VERSION") ?? "v2") as "v1" | "v2";
  const airflow = airflowBaseUrl
    ? {
        baseUrl: airflowBaseUrl,
        apiVersion,
        username: envString(env, "AIRFLOW_USERNAME", ""),
        password: envString(env, "AIRFLOW_PASSWORD", ""),
      }
    : undefined;

  const provider = cfg.gitProvider ?? envOptional(env, "GIT_PROVIDER");
  const ref = cfg.gitRef ?? envOptional(env, "GIT_REF");
  let git: ResolvedConfig["git"];
  if (provider === "github") {
    const repo = cfg.githubRepo ?? envOptional(env, "GITHUB_REPO");
    if (repo) {
      git = {
        provider,
        repo,
        apiUrl: cfg.githubApiUrl ?? envOptional(env, "GITHUB_API_URL") ?? "https://api.github.com",
        token: envOptional(env, "GITHUB_TOKEN"),
        ref,
      };
    }
  } else if (provider === "gitlab") {
    const project = cfg.gitlabProject ?? envOptional(env, "GITLAB_PROJECT");
    if (project) {
      git = {
        provider,
        project,
        apiUrl: cfg.gitlabApiUrl ?? envOptional(env, "GITLAB_API_URL") ?? "https://gitlab.com/api/v4",
        token: envOptional(env, "GITLAB_TOKEN"),
        ref,
      };
    }
  } else if (provider === "local") {
    const repoPath = cfg.localRepoPath ?? envOptional(env, "LOCAL_REPO_PATH");
    if (repoPath) git = { provider, repoPath, ref };
  }

  const databricksHost = cfg.databricksHost ?? envOptional(env, "DATABRICKS_HOST");
  const clientId = envOptional(env, "DATABRICKS_CLIENT_ID");
  const clientSecret = envOptional(env, "DATABRICKS_CLIENT_SECRET");
  const databricks =
    databricksHost && clientId && clientSecret
      ? {
          host: databricksHost.replace(/\/+$/, ""),
          clientId,
          clientSecret,
          lineageCatalogs: (cfg.databricksLineageCatalogs ?? envOptional(env, "DATABRICKS_LINEAGE_CATALOGS") ?? "")
            .split(",")
            .map((c) => c.trim())
            .filter((c) => /^[A-Za-z0-9_-]+$/.test(c)),
        }
      : undefined;

  const gitPathPrefixes = (cfg.gitPathPrefixes ?? envOptional(env, "GIT_PATH_PREFIXES") ?? "")
    .split(",")
    .map((p) => p.trim().replace(/^\.?\/+/, ""))
    .filter((p) => p && !p.split("/").includes(".."))
    .map((p) => (p.endsWith("/") ? p : `${p}/`));

  const gcpProject = cfg.gcpProject ?? envOptional(env, "GCP_LAKEHOUSE_PROJECT") ?? envOptional(env, "GOOGLE_CLOUD_PROJECT");
  const gcpRegion = cfg.gcpRegion ?? envOptional(env, "GCP_LAKEHOUSE_REGION") ?? "asia-southeast1";
  const gcpCreds = envOptional(env, "GCP_LAKEHOUSE_CREDENTIALS") ?? envOptional(env, "GOOGLE_APPLICATION_CREDENTIALS");
  const gcp = gcpProject ? { project: gcpProject, region: gcpRegion, credentialsFile: gcpCreds } : undefined;

  return {
    airflow,
    git,
    gitPathPrefixes,
    dbtManifestPath: cfg.dbtManifestPath ?? envOptional(env, "DBT_MANIFEST_PATH"),
    lineageMapPath: cfg.lineageMapPath ?? envOptional(env, "LINEAGE_MAP_PATH"),
    maxLogChars: cfg.maxLogChars ?? envInt(env, "MAX_LOG_CHARS", 24_000),
    databricks,
    gcp,
  };
}
