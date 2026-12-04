import type { GcpClient } from "@openclaw-line/shared";

/**
 * Metadata-only Dataplex Data Lineage lookup for BigQuery tables (replaces Unity Catalog lineage).
 * Uses `datalineage.googleapis.com/v1/projects/{project}/locations/{location}:searchLinks`
 * (requires only `roles/datalineage.viewer`; never reads table rows).
 */

type LineageLink = {
  source?: { fullyQualifiedName?: string };
  target?: { fullyQualifiedName?: string };
};

type SearchLinksResponse = { links?: LineageLink[] };

const MAX_HOPS = 4;
const MAX_TABLES = 40;

export function toBigQueryFqn(tableRef: string): string {
  const cleaned = tableRef.replace(/`/g, "").replace(/^bigquery:/, "").trim();
  return `bigquery:${cleaned}`;
}

export function fromFqn(fqn: string | undefined): string | undefined {
  if (!fqn) return undefined;
  return fqn.replace(/^bigquery:/, "");
}

export async function buildDataplexLineageSection(
  client: Pick<GcpClient, "postReadOnly">,
  opts: { project: string; location: string; tables: string[] },
): Promise<string> {
  const uniqueTables = [...new Set(opts.tables.map((t) => t.replace(/`/g, "").trim()).filter(Boolean))];
  const header = `DATAPLEX DATA LINEAGE (project: ${opts.project}, location: ${opts.location})`;
  if (!uniqueTables.length) {
    return `${header}\nTables NOT refreshed by this run: none identified\nFurther downstream tables: none`;
  }

  try {
    const endpoint = `https://datalineage.googleapis.com/v1/projects/${encodeURIComponent(opts.project)}/locations/${encodeURIComponent(opts.location)}:searchLinks`;
    const seen = new Set<string>(uniqueTables);
    const downstream: string[] = [];
    let frontier = [...uniqueTables];

    for (let hop = 0; hop < MAX_HOPS && frontier.length && seen.size < MAX_TABLES; hop++) {
      const nextFrontier: string[] = [];
      for (const tbl of frontier) {
        const res = await client.postReadOnly<SearchLinksResponse>(endpoint, {
          source: { fullyQualifiedName: toBigQueryFqn(tbl) },
          pageSize: 50,
        });
        for (const link of res.links ?? []) {
          const target = fromFqn(link.target?.fullyQualifiedName);
          if (!target || seen.has(target)) continue;
          seen.add(target);
          downstream.push(target);
          nextFrontier.push(target);
          if (seen.size >= MAX_TABLES) break;
        }
      }
      frontier = nextFrontier;
    }

    return [
      header,
      `Tables NOT refreshed by this run: ${uniqueTables.join("; ")}`,
      `Further downstream tables: ${downstream.length ? downstream.join("; ") : "none recorded"}`,
    ].join("\n");
  } catch (err) {
    return `${header}\nTables NOT refreshed by this run: ${uniqueTables.join("; ")}\nunavailable: ${(err as Error).message}`;
  }
}
