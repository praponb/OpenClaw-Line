import { createSign } from "node:crypto";
import { readFileSync } from "node:fs";

/**
 * Minimal zero-dependency read-only Google Cloud REST client.
 *
 * Authenticates with a Service Account JSON key (RS256 JWT assertion to
 * oauth2.googleapis.com/token) requesting strictly the read-only scope
 * `https://www.googleapis.com/auth/cloud-platform.read-only`, or an explicit
 * bearer token for unit tests. Only GET and allowlisted read-only query RPCs
 * (`:list`, `:searchLinks`) are permitted.
 */

export type GcpServiceAccountKey = {
  client_email: string;
  private_key: string;
  token_uri?: string;
};

export type GcpClientOptions = {
  credentialsFile?: string;
  serviceAccount?: GcpServiceAccountKey;
  accessToken?: string;
  timeoutMs?: number;
  fetch?: typeof fetch;
  now?: () => number;
};

const READ_ONLY_SCOPE = "https://www.googleapis.com/auth/cloud-platform.read-only";
const DEFAULT_TOKEN_URI = "https://oauth2.googleapis.com/token";
const ALLOWED_READ_ONLY_POST_SUFFIXES = [":list", ":searchLinks"];

const tokenCache = new Map<string, { token: string; expiresAt: number }>();

export class GcpClient {
  private readonly fetchFn: typeof fetch;
  private readonly now: () => number;
  private readonly timeoutMs: number;
  private readonly key?: GcpServiceAccountKey;

  constructor(private readonly opts: GcpClientOptions) {
    this.fetchFn = opts.fetch ?? fetch;
    this.now = opts.now ?? Date.now;
    this.timeoutMs = opts.timeoutMs ?? 20_000;
    if (opts.serviceAccount) {
      this.key = opts.serviceAccount;
    } else if (opts.credentialsFile) {
      const parsed = JSON.parse(readFileSync(opts.credentialsFile, "utf8")) as Partial<GcpServiceAccountKey>;
      if (!parsed.client_email || !parsed.private_key) {
        throw new Error("GCP credentials file is missing client_email or private_key");
      }
      this.key = {
        client_email: parsed.client_email,
        private_key: parsed.private_key,
        token_uri: parsed.token_uri,
      };
    }
  }

  async get<T>(url: string): Promise<T> {
    const token = await this.token();
    const res = await this.fetchFn(url, {
      headers: { Authorization: `Bearer ${token}`, Accept: "application/json" },
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!res.ok) throw new Error(`GCP API ${res.status} on ${safeUrl(url)}: ${(await res.text()).slice(0, 240)}`);
    return (await res.json()) as T;
  }

  /** Strictly read-only RPC POSTs (Cloud Logging `entries:list`, Dataplex Lineage `:searchLinks`). */
  async postReadOnly<T>(url: string, body: unknown): Promise<T> {
    const pathOnly = url.split("?")[0] ?? url;
    if (!ALLOWED_READ_ONLY_POST_SUFFIXES.some((suffix) => pathOnly.endsWith(suffix))) {
      throw new Error(`Refused non-read-only GCP POST endpoint: ${safeUrl(url)}`);
    }
    const token = await this.token();
    const res = await this.fetchFn(url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": "application/json",
        Accept: "application/json",
      },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!res.ok) throw new Error(`GCP API ${res.status} on ${safeUrl(url)}: ${(await res.text()).slice(0, 240)}`);
    return (await res.json()) as T;
  }

  private async token(): Promise<string> {
    if (this.opts.accessToken) return this.opts.accessToken;
    if (!this.key) throw new Error("GCP credentials are not configured (set GCP_LAKEHOUSE_CREDENTIALS or GOOGLE_APPLICATION_CREDENTIALS).");

    const cacheKey = this.key.client_email;
    const cached = tokenCache.get(cacheKey);
    if (cached && cached.expiresAt > this.now() + 60_000) return cached.token;

    const tokenUri = this.key.token_uri ?? DEFAULT_TOKEN_URI;
    const iat = Math.floor(this.now() / 1000);
    const exp = iat + 3600;
    const header = b64url(JSON.stringify({ alg: "RS256", typ: "JWT" }));
    const claims = b64url(
      JSON.stringify({
        iss: this.key.client_email,
        scope: READ_ONLY_SCOPE,
        aud: tokenUri,
        iat,
        exp,
      }),
    );
    const signer = createSign("RSA-SHA256");
    signer.update(`${header}.${claims}`);
    const signature = b64url(signer.sign(this.key.private_key));
    const assertion = `${header}.${claims}.${signature}`;

    const res = await this.fetchFn(tokenUri, {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: `grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion=${encodeURIComponent(assertion)}`,
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!res.ok) throw new Error(`GCP OAuth token request failed with HTTP ${res.status}`);
    const payload = (await res.json()) as { access_token?: string; expires_in?: number };
    if (!payload.access_token) throw new Error("GCP OAuth response had no access_token");
    tokenCache.set(cacheKey, {
      token: payload.access_token,
      expiresAt: this.now() + (payload.expires_in ?? 3600) * 1000,
    });
    return payload.access_token;
  }
}

function b64url(input: string | Buffer): string {
  return Buffer.from(input).toString("base64").replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function safeUrl(url: string): string {
  return url.split("?")[0] ?? url;
}

/** Test hook. */
export function clearGcpTokenCache(): void {
  tokenCache.clear();
}
