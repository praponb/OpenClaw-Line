import { AirflowClient, DatabricksClient, sanitize, type DagRun, type TaskDefinition, type TaskInstance } from "@openclaw-line/shared";

/**
 * Databricks job status for the dashboard (GET /api/pipeline): the latest runs
 * of one job with their task states. Read-only service principal (CAN_VIEW on
 * the job). Cached briefly so dashboard refreshes don't hit the Jobs API each time.
 */

export type PipelineStatusConfig = { host: string; clientId: string; clientSecret: string; jobId: string };

export type PipelineTask = {
  key: string;
  state: string;
  startedAt: number | null;
  endedAt: number | null;
  /** Time spent waiting for compute (queue + setup) and doing work; null until Databricks reports them. */
  waitSeconds: number | null;
  runSeconds: number | null;
};

export type PipelineRun = {
  runId: string;
  state: string;
  startedAt: number | null;
  endedAt: number | null;
  durationSeconds: number | null;
  runDate: string | null;
  fault: string | null;
  trigger: string | null;
  url: string | null;
  tasks: PipelineTask[];
};

export type PipelineData =
  | { enabled: false }
  | { enabled: true; generatedAt: number; provider?: "gcp" | "databricks"; job: { id: string; name: string | null; url: string }; runs: PipelineRun[]; error?: string };

type ApiTask = {
  task_key: string;
  attempt_number?: number;
  start_time?: number;
  end_time?: number;
  depends_on?: { task_key: string }[];
  state?: { life_cycle_state?: string; result_state?: string };
  queue_duration?: number;
  setup_duration?: number;
  execution_duration?: number;
};

type ApiRun = {
  run_id: number;
  run_name?: string;
  start_time?: number;
  end_time?: number;
  run_duration?: number;
  trigger?: string;
  run_page_url?: string;
  state?: { life_cycle_state?: string; result_state?: string };
  job_parameters?: { name: string; value?: string; default?: string }[];
  tasks?: ApiTask[];
};

const CACHE_MS = 20_000;

export class PipelineStatus {
  private readonly client: DatabricksClient;
  private cached: { at: number; data: PipelineData } | undefined;

  constructor(
    private readonly cfg: PipelineStatusConfig,
    private readonly deps: { fetch?: typeof fetch; now?: () => number } = {},
  ) {
    this.client = new DatabricksClient({ host: cfg.host, clientId: cfg.clientId, clientSecret: cfg.clientSecret, fetch: deps.fetch, now: deps.now });
  }

  /** Runs and compute time of the job since `since` (ms), e.g. the start of the month. */
  month(since: number): Promise<MonthCompute> {
    return monthCompute(this.client, this.cfg.jobId, since);
  }

  async get(): Promise<PipelineData> {
    const now = (this.deps.now ?? Date.now)();
    if (this.cached && now - this.cached.at < CACHE_MS) return this.cached.data;
    const job = { id: this.cfg.jobId, name: null as string | null, url: `${this.cfg.host.replace(/\/+$/, "")}/jobs/${this.cfg.jobId}` };
    let data: PipelineData;
    try {
      const res = await this.client.get<{ runs?: ApiRun[] }>(`/api/2.2/jobs/runs/list?job_id=${encodeURIComponent(this.cfg.jobId)}&limit=10&expand_tasks=true`);
      const runs = (res.runs ?? []).map(toRun);
      job.name = res.runs?.[0]?.run_name ?? null;
      data = { enabled: true, generatedAt: now, provider: "databricks", job, runs };
    } catch (err) {
      data = { enabled: true, generatedAt: now, provider: "databricks", job, runs: [], error: sanitize((err as Error).message) };
    }
    this.cached = { at: now, data };
    return data;
  }
}

export type MonthCompute = { runs: number; succeeded: number; failed: number; computeSeconds: number; waitSeconds: number; since: number };

export async function monthCompute(client: DatabricksClient, jobId: string, since: number): Promise<MonthCompute> {
  const out: MonthCompute = { runs: 0, succeeded: 0, failed: 0, computeSeconds: 0, waitSeconds: 0, since };
  let pageToken = "";
  for (let page = 0; page < 10; page++) {
    const res = await client.get<{ runs?: ApiRun[]; next_page_token?: string }>(
      `/api/2.2/jobs/runs/list?job_id=${encodeURIComponent(jobId)}&start_time_from=${since}&expand_tasks=true&limit=25${pageToken ? `&page_token=${encodeURIComponent(pageToken)}` : ""}`,
    );
    for (const r of res.runs ?? []) {
      const run = toRun(r);
      out.runs++;
      if (run.state === "SUCCESS") out.succeeded++;
      else if (r.end_time) out.failed++;
      for (const t of run.tasks) {
        out.computeSeconds += t.runSeconds ?? 0;
        out.waitSeconds += t.waitSeconds ?? 0;
      }
    }
    if (!res.next_page_token) break;
    pageToken = res.next_page_token;
  }
  return out;
}

/** One state word per run/task: the result once finished, else the life-cycle state. */
function stateOf(s: ApiRun["state"]): string {
  return (s?.result_state ?? s?.life_cycle_state ?? "UNKNOWN").toUpperCase();
}

const ms = (v: number | undefined) => (v && v > 0 ? v : null);

function toRun(r: ApiRun): PipelineRun {
  const param = (name: string) => {
    const p = r.job_parameters?.find((x) => x.name === name);
    const v = p?.value ?? p?.default;
    return v ? v : null;
  };
  const startedAt = ms(r.start_time);
  const endedAt = ms(r.end_time);
  return {
    runId: String(r.run_id),
    state: stateOf(r.state),
    startedAt,
    endedAt,
    durationSeconds: r.run_duration ? Math.round(r.run_duration / 1000) : startedAt && endedAt ? Math.round((endedAt - startedAt) / 1000) : null,
    runDate: param("run_date"),
    fault: param("inject_fault"),
    trigger: r.trigger ?? null,
    url: r.run_page_url && /^https:\/\//.test(r.run_page_url) ? r.run_page_url : null,
    tasks: orderTasks(latestAttempts(r.tasks ?? [])).map(toTask),
  };
}

function toTask(t: ApiTask): PipelineTask {
  const wait = (t.queue_duration ?? 0) + (t.setup_duration ?? 0);
  const reported = t.execution_duration !== undefined || t.setup_duration !== undefined || t.queue_duration !== undefined;
  const ran = reported && (wait > 0 || (t.execution_duration ?? 0) > 0);
  return {
    key: t.task_key,
    state: stateOf(t.state),
    startedAt: ms(t.start_time),
    endedAt: ms(t.end_time),
    waitSeconds: ran ? Math.round(wait / 1000) : null,
    runSeconds: ran ? Math.round((t.execution_duration ?? 0) / 1000) : null,
  };
}

function latestAttempts(tasks: ApiTask[]): ApiTask[] {
  const byKey = new Map<string, ApiTask>();
  for (const t of tasks) {
    const prev = byKey.get(t.task_key);
    if (!prev || (t.attempt_number ?? 0) >= (prev.attempt_number ?? 0)) byKey.set(t.task_key, t);
  }
  return [...byKey.values()];
}

/** Dependency order (the API returns tasks unordered); ties keep the key order. */
function orderTasks(tasks: ApiTask[]): ApiTask[] {
  const byKey = new Map(tasks.map((t) => [t.task_key, t]));
  const done = new Set<string>();
  const out: ApiTask[] = [];
  const visit = (t: ApiTask, seen: Set<string>) => {
    if (done.has(t.task_key) || seen.has(t.task_key)) return;
    seen.add(t.task_key);
    for (const d of t.depends_on ?? []) {
      const dep = byKey.get(d.task_key);
      if (dep) visit(dep, seen);
    }
    done.add(t.task_key);
    out.push(t);
  };
  for (const t of [...tasks].sort((a, b) => a.task_key.localeCompare(b.task_key))) visit(t, new Set());
  return out;
}

export type AirflowPipelineConfig = { dagId: string; publicBaseUrl?: string; provider?: "gcp" | "databricks" };

/**
 * Airflow-backed pipeline status for the dashboard (GET /api/pipeline): reads the
 * latest runs and task instances of a DAG (e.g. `gcp_daily_revenue`) via the
 * existing read-only Airflow Viewer account.
 */
export class AirflowPipelineStatus {
  private cached: { at: number; data: PipelineData } | undefined;

  constructor(
    private readonly airflow: Pick<AirflowClient, "listDagRuns" | "listTaskInstances" | "listTasks">,
    private readonly cfg: AirflowPipelineConfig,
    private readonly deps: { now?: () => number } = {},
  ) {}

  async get(): Promise<PipelineData> {
    const now = (this.deps.now ?? Date.now)();
    if (this.cached && now - this.cached.at < CACHE_MS) return this.cached.data;
    const provider = this.cfg.provider ?? "gcp";
    const base = this.cfg.publicBaseUrl?.replace(/\/+$/, "");
    const jobUrl = base && /^https?:\/\//.test(base) ? `${base}/dags/${encodeURIComponent(this.cfg.dagId)}` : "";
    const job = { id: this.cfg.dagId, name: this.cfg.dagId, url: jobUrl };
    let data: PipelineData;
    try {
      const [dagRuns, taskDefs] = await Promise.all([
        this.airflow.listDagRuns(this.cfg.dagId, 10),
        this.airflow.listTasks(this.cfg.dagId).catch(() => [] as TaskDefinition[]),
      ]);
      const taskOrder = topoOrder(taskDefs);
      const runs = await Promise.all(
        dagRuns.map(async (r) => {
          const tis = await this.airflow.listTaskInstances(this.cfg.dagId, r.dag_run_id).catch(() => [] as TaskInstance[]);
          return toAirflowRun(r, tis, taskOrder, jobUrl);
        }),
      );
      data = { enabled: true, generatedAt: now, provider, job, runs };
    } catch (err) {
      data = { enabled: true, generatedAt: now, provider, job, runs: [], error: sanitize((err as Error).message) };
    }
    this.cached = { at: now, data };
    return data;
  }
}

function mapAirflowState(state: string | null | undefined): string {
  const s = (state ?? "").toLowerCase();
  if (s === "success") return "SUCCESS";
  if (s === "failed") return "FAILED";
  if (s === "running") return "RUNNING";
  if (s === "queued" || s === "scheduled") return "PENDING";
  if (s === "upstream_failed") return "UPSTREAM_FAILED";
  if (s === "skipped") return "SKIPPED";
  if (!s || s === "none") return "WAITING";
  return s.toUpperCase();
}

function parseIsoMs(v: string | null | undefined): number | null {
  if (!v) return null;
  const n = Date.parse(v);
  return Number.isFinite(n) ? n : null;
}

function bangkokDateOf(msVal: number | null): string | null {
  if (!msVal) return null;
  return new Date(msVal + 7 * 3600_000).toISOString().slice(0, 10);
}

function toAirflowRun(r: DagRun, tis: TaskInstance[], taskOrder: string[], jobUrl: string): PipelineRun {
  const startedAt = parseIsoMs(r.start_date) ?? parseIsoMs(r.run_after);
  const endedAt = parseIsoMs(r.end_date);
  const logicalMs = parseIsoMs(r.logical_date) ?? parseIsoMs(r.run_after) ?? startedAt;
  const byId = new Map(tis.map((t) => [t.task_id, t]));
  const keys = [...taskOrder, ...tis.map((t) => t.task_id).filter((id) => !taskOrder.includes(id))];
  const tasks: PipelineTask[] = keys.map((key) => {
    const t = byId.get(key);
    const tStart = parseIsoMs(t?.start_date);
    const tEnd = parseIsoMs(t?.end_date);
    return {
      key,
      state: mapAirflowState(t?.state),
      startedAt: tStart,
      endedAt: tEnd,
      waitSeconds: null,
      runSeconds: tStart && tEnd ? Math.max(0, Math.round((tEnd - tStart) / 1000)) : null,
    };
  });
  const faultRaw = r.conf && typeof r.conf.inject_fault === "string" ? r.conf.inject_fault : null;
  const runUrl = jobUrl ? `${jobUrl}/runs/${encodeURIComponent(r.dag_run_id)}` : null;
  return {
    runId: r.dag_run_id,
    state: mapAirflowState(r.state),
    startedAt,
    endedAt,
    durationSeconds: startedAt && endedAt ? Math.max(0, Math.round((endedAt - startedAt) / 1000)) : null,
    runDate: bangkokDateOf(logicalMs),
    fault: faultRaw,
    trigger: r.run_type ?? null,
    url: runUrl,
    tasks,
  };
}

function topoOrder(defs: TaskDefinition[]): string[] {
  const indeg = new Map<string, number>();
  const down = new Map<string, string[]>();
  for (const d of defs) {
    indeg.set(d.task_id, indeg.get(d.task_id) ?? 0);
    down.set(d.task_id, d.downstream_task_ids ?? []);
    for (const c of d.downstream_task_ids ?? []) indeg.set(c, (indeg.get(c) ?? 0) + 1);
  }
  const queue = [...indeg.entries()].filter(([, n]) => n === 0).map(([id]) => id).sort();
  const out: string[] = [];
  while (queue.length) {
    const id = queue.shift()!;
    out.push(id);
    for (const c of down.get(id) ?? []) {
      const next = (indeg.get(c) ?? 1) - 1;
      indeg.set(c, next);
      if (next === 0) queue.push(c);
    }
  }
  for (const d of defs) if (!out.includes(d.task_id)) out.push(d.task_id);
  return out;
}
