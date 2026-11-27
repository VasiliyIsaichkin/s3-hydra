import { randomUUID } from "node:crypto";
import { presign, sha256, signHeaders, type SignedRequest } from "./sigv4";

export interface ProbeResult {
  id: string;
  category: string;
  status: "pass" | "fail";
  expected: string;
  actual: string;
}
export interface Reply { status: number; headers: Headers; body: Buffer; text: string }
export interface Options {
  headers?: Record<string, string>;
  body?: string | Uint8Array;
  query?: Record<string, string>;
  presigned?: boolean;
  time?: Date;
  expires?: number;
  payloadHash?: string;
  accessKey?: string;
}
class ProbeFailure extends Error {}
export function check(value: unknown, observation: string): asserts value {
  if (!value) throw new ProbeFailure(observation);
}
export function localEndpoint(value: string): URL {
  let url: URL;
  try { url = new URL(value); } catch { throw new ProbeFailure("Некорректный локальный endpoint"); }
  check(url.protocol === "http:" && ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname)
    && !url.username && !url.password && url.pathname === "/" && !url.search && !url.hash,
  "Допустим только loopback HTTP endpoint без пути, query и credentials");
  // localhost не разрешается через DNS и не может увести пробы за loopback.
  if (url.hostname === "localhost") url.hostname = "127.0.0.1";
  return url;
}
export function xml(text: string, tag: string): string {
  const value = new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)</${tag}>`).exec(text)?.[1] ?? "";
  return value.replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">").replace(/&amp;/g, "&");
}
export function describe(reply: Reply): string {
  const code = xml(reply.text, "Code");
  const safeCode = /^[A-Za-z0-9]+$/.test(code) ? code : "—";
  const range = reply.headers.get("content-range") ?? "—";
  return `HTTP ${reply.status}; Code=${safeCode}; bytes=${reply.body.length}; Content-Range=${/^bytes (?:\d+-\d+|\*)\/(?:\d+|\*)$/.test(range) ? range : "—"}`;
}
export function status(reply: Reply, wanted: number, code?: string | string[]): void {
  check(reply.status === wanted, describe(reply));
  if (code) check((Array.isArray(code) ? code : [code]).includes(xml(reply.text, "Code")), describe(reply));
}
export function bytes(reply: Reply, wanted: Uint8Array, wantedStatus = 200): string {
  status(reply, wantedStatus);
  check(reply.body.equals(wanted), `${describe(reply)}; SHA-256=${sha256(reply.body)}; неверные байты`);
  check(reply.headers.get("content-length") === String(wanted.length), `${describe(reply)}; неверный Content-Length`);
  return `${describe(reply)}; SHA-256=${sha256(reply.body)}`;
}

export class S3Client {
  readonly endpoint: URL;
  readonly keys = new Set<string>();
  readonly uploads = new Map<string, string>();
  readonly results: ProbeResult[] = [];
  constructor(endpoint: string, private accessKey: string, private secretKey: string) {
    this.endpoint = localEndpoint(endpoint);
  }
  key(label: string): string {
    const key = `${label}-${randomUUID()}.bin`;
    this.keys.add(key);
    return key;
  }
  signed(method: string, key?: string, options: Options = {}): SignedRequest {
    const url = new URL(key ? `/compat/${encodeURIComponent(key)}` : "/compat", this.endpoint);
    for (const [name, value] of Object.entries(options.query ?? {})) url.searchParams.set(name, value);
    const input = { method, url, accessKey: options.accessKey ?? this.accessKey, secretKey: this.secretKey,
      headers: options.headers, body: options.body, time: options.time, payloadHash: options.payloadHash };
    return options.presigned ? presign(input, options.expires) : signHeaders(input);
  }
  async request(method: string, key?: string, options: Options = {}): Promise<Reply> {
    return this.send(method, this.signed(method, key, options), options.body);
  }
  async send(method: string, request: SignedRequest, body?: string | Uint8Array): Promise<Reply> {
    check(request.url.origin === this.endpoint.origin && !request.url.username && !request.url.password,
      "Запрос за пределы локального endpoint запрещён");
    check(body === undefined || Buffer.byteLength(body) <= 7 * 1024 * 1024, "Превышен лимит тела пробы 7 MiB");
    try {
      const options: RequestInit & { proxy: string } = { method, headers: request.headers,
        body: typeof body === "string" || body === undefined ? body : new Uint8Array(body),
        redirect: "error", signal: AbortSignal.timeout(15_000), proxy: "" };
      const response = await fetch(request.url, options);
      const chunks: Uint8Array[] = [];
      let size = 0;
      if (response.body) {
        const reader = response.body.getReader();
        while (true) {
          const next = await reader.read();
          if (next.done) break;
          size += next.value.length;
          if (size > 8 * 1024 * 1024) { await reader.cancel(); throw new ProbeFailure("Ответ превысил 8 MiB"); }
          chunks.push(next.value);
        }
      }
      const data = Buffer.concat(chunks);
      return { status: response.status, headers: response.headers, body: data, text: data.toString("utf8") };
    } catch (error) {
      if (error instanceof ProbeFailure) throw error;
      // Ошибки fetch могут содержать presigned URL; их сообщения не публикуем.
      throw new ProbeFailure(error instanceof DOMException && error.name === "TimeoutError"
        ? "Локальный HTTP timeout (15 s)" : "Ошибка локального HTTP, redirect либо разрыв соединения");
    }
  }
  async run(id: string, category: string, expected: string, task: () => Promise<string | void>): Promise<boolean> {
    try {
      const actual = await task();
      this.results.push({ id, category, expected, actual: actual ?? "Соответствует", status: "pass" });
      return true;
    } catch (error) {
      const actual = error instanceof ProbeFailure ? error.message : "Ошибка исполнения пробы (сообщение скрыто)";
      this.results.push({ id, category, expected, actual, status: "fail" });
      return false;
    }
  }
  async cleanup(): Promise<void> {
    await this.run("cleanup-owned-data", "cleanup", "Все собственные upload и объекты удалены", async () => {
      const failures: string[] = [];
      for (const [uploadId, key] of this.uploads) {
        let phase = "Abort собственного upload";
        try {
          const reply = await this.request("DELETE", key, { query: { uploadId } });
          check(reply.status === 204 || (reply.status === 404 && xml(reply.text, "Code") === "NoSuchUpload"), describe(reply));
          phase = "ListParts после Abort";
          status(await this.request("GET", key, { query: { uploadId } }), 404, "NoSuchUpload");
        } catch (error) { failures.push(`${phase}: ${error instanceof ProbeFailure ? error.message : "ошибка исполнения"}`); }
      }
      for (const key of this.keys) {
        let phase = "DELETE собственного объекта";
        try {
          status(await this.request("DELETE", key), 204);
          phase = "GET после DELETE";
          status(await this.request("GET", key), 404, "NoSuchKey");
        } catch (error) { failures.push(`${phase}: ${error instanceof ProbeFailure ? error.message : "ошибка исполнения"}`); }
      }
      check(failures.length === 0, `Не подтверждена очистка (${failures.length}): ${[...new Set(failures)].join("; ")}`);
      return `Удалены собственные объекты (${this.keys.size}); посторонние ключи не затронуты`;
    });
  }
}
