import { describe, expect, it } from "vitest";
import { GcpClient } from "@openclaw-line/shared";
import { resolveConfig } from "../src/config.js";
import { getGcpJobError, mapGcsScriptToRepoPath } from "../src/tools/gcpJobRun.js";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

describe("get_gcp_job_error", () => {
  const cfg = resolveConfig({}, { GCP_LAKEHOUSE_PROJECT: "moukda-lakehouse", GCP_LAKEHOUSE_REGION: "asia-southeast1" });

  it("maps GCS spark_jobs URI to repository path", () => {
    expect(mapGcsScriptToRepoPath("gs://moukda-lakehouse-openclaw-data/spark_jobs/02_bronze_ingest.py")).toBe(
      "gcp_migration/spark_jobs/02_bronze_ingest.py",
    );
    expect(mapGcsScriptToRepoPath("gs://other/path.py")).toBeUndefined();
  });

  it("fetches Dataproc Serverless batch state, Cloud Logging traceback, and Dataplex lineage", async () => {
    const calls: { url: string; method: string }[] = [];
    const fakeFetch: typeof fetch = async (input, init) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      calls.push({ url, method });
      if (url.includes("/batches/openclaw-bronze-123")) {
        return jsonResponse({
          state: "FAILED",
          stateMessage: "PySpark job failed with exit code 1",
          createTime: "2026-12-04T03:00:00Z",
          stateTime: "2026-12-04T03:02:10Z",
          labels: { stage: "bronze" },
          pysparkBatch: {
            mainPythonFileUri: "gs://moukda-lakehouse-openclaw-data/spark_jobs/02_bronze_ingest.py",
            args: ["--project=moukda-lakehouse", "--run-date=2026-12-04"],
          },
        });
      }
      if (url.includes("logging.googleapis.com/v2/entries:list")) {
        return jsonResponse({
          entries: [
            { textPayload: "ValueError: Schema drift in events.json (Authorization: Bearer dummy-secret-token-value-123456)" },
            { textPayload: 'File "02_bronze_ingest.py", line 88, in main' },
          ],
        });
      }
      if (url.includes("datalineage.googleapis.com")) {
        const body = JSON.parse(String(init?.body ?? "{}")) as { source?: { fullyQualifiedName?: string } };
        if (body.source?.fullyQualifiedName === "bigquery:moukda-lakehouse.bronze_revenue.stripe_events") {
          return jsonResponse({
            links: [{ target: { fullyQualifiedName: "bigquery:moukda-lakehouse.silver_revenue.stripe_transactions" } }],
          });
        }
        if (body.source?.fullyQualifiedName === "bigquery:moukda-lakehouse.silver_revenue.stripe_transactions") {
          return jsonResponse({
            links: [{ target: { fullyQualifiedName: "bigquery:moukda-lakehouse.gold_revenue.daily_revenue" } }],
          });
        }
        return jsonResponse({ links: [] });
      }
      return jsonResponse({}, 404);
    };

    const out = await getGcpJobError(
      { job_type: "dataproc_batch", job_id: "openclaw-bronze-123" },
      cfg,
      { fetch: fakeFetch, accessToken: "test-token" },
    );

    expect(out).toContain("gcp_batch_id=openclaw-bronze-123");
    expect(out).toContain("repo path: gcp_migration/spark_jobs/02_bronze_ingest.py");
    expect(out).toContain("Schema drift in events.json");
    expect(out).not.toContain("dummy-secret-token-value-123456");
    expect(out).toContain("[REDACTED:");
    expect(out).toContain("Tables NOT refreshed by this run: moukda-lakehouse.bronze_revenue.stripe_events");
    expect(out).toContain("Further downstream tables: moukda-lakehouse.silver_revenue.stripe_transactions; moukda-lakehouse.gold_revenue.daily_revenue");
    expect(calls.some((c) => c.method === "GET" && c.url.includes("dataproc.googleapis.com"))).toBe(true);
  });

  it("fetches BigQuery job errorResult and Dataplex lineage", async () => {
    const fakeFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url.includes("bigquery.googleapis.com")) {
        return jsonResponse({
          status: {
            state: "DONE",
            errorResult: {
              reason: "invalidQuery",
              message: "Schema drift in events-2026-12-04.json: 213/213 events have fields outside the expected schema. Unexpected fields: amount_cents.",
            },
          },
          configuration: {
            query: {
              query: "DELETE FROM `moukda-lakehouse.silver_revenue.stripe_transactions` WHERE txn_date = @run_date;",
              maximumBytesBilled: "1000000000",
            },
          },
          statistics: {
            startTime: "1796356000000",
            endTime: "1796356005000",
            query: { totalBytesBilled: "10485760" },
          },
        });
      }
      if (url.includes("datalineage.googleapis.com")) {
        return jsonResponse({
          links: [{ target: { fullyQualifiedName: "bigquery:moukda-lakehouse.gold_revenue.daily_revenue" } }],
        });
      }
      return jsonResponse({}, 404);
    };

    const out = await getGcpJobError(
      { job_type: "bigquery_job", job_id: "bqjob_r999_001" },
      cfg,
      { fetch: fakeFetch, accessToken: "test-token" },
    );

    expect(out).toContain("gcp_bq_job_id=bqjob_r999_001");
    expect(out).toContain("Unexpected fields: amount_cents");
    expect(out).toContain("bytes_billed: 10485760");
    expect(out).toContain("moukda-lakehouse.silver_revenue.stripe_transactions");
    expect(out).toContain("moukda-lakehouse.gold_revenue.daily_revenue");
  });

  it("refuses non-read-only GCP POST endpoints", async () => {
    const client = new GcpClient({ accessToken: "test-token" });
    await expect(
      client.postReadOnly("https://dataproc.googleapis.com/v1/projects/moukda-lakehouse/locations/asia-southeast1/batches", {}),
    ).rejects.toThrow("Refused non-read-only GCP POST endpoint");
  });
});
