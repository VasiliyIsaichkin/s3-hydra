import { createHash, createHmac } from "node:crypto";

export interface SignInput {
  method: string;
  url: string | URL;
  accessKey: string;
  secretKey: string;
  body?: string | Uint8Array;
  headers?: Record<string, string>;
  time?: Date;
  payloadHash?: string;
  region?: string;
}

export interface SignedRequest {
  url: URL;
  headers: Record<string, string>;
  signature: string;
  scope: string;
  amzDate: string;
  signingKey: Buffer;
}

export function sha256(value: string | Uint8Array): string {
  return createHash("sha256").update(value).digest("hex");
}

export function hmac(key: string | Uint8Array, value: string): Buffer {
  return createHmac("sha256", key).update(value).digest();
}

function uriEncode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g,
    (char) => `%${char.charCodeAt(0).toString(16).toUpperCase()}`);
}

export function canonicalQuery(query: URLSearchParams): string {
  return [...query].map(([key, value]) => [uriEncode(key), uriEncode(value)] as const)
    .sort(([ak, av], [bk, bv]) => ak < bk ? -1 : ak > bk ? 1 : av < bv ? -1 : av > bv ? 1 : 0)
    .map(([key, value]) => `${key}=${value}`).join("&");
}

function setup(input: SignInput): Omit<SignedRequest, "signature"> {
  const url = new URL(input.url);
  const headers = Object.fromEntries(Object.entries(input.headers ?? {})
    .map(([key, value]) => [key.toLowerCase(), value.trim().replace(/\s+/g, " ")]));
  headers.host = url.host;
  const amzDate = (input.time ?? new Date()).toISOString().replace(/[:-]|\.\d{3}/g, "");
  const date = amzDate.slice(0, 8);
  const region = input.region ?? "us-east-1";
  const scope = `${date}/${region}/s3/aws4_request`;
  const signingKey = hmac(hmac(hmac(hmac(`AWS4${input.secretKey}`, date), region), "s3"), "aws4_request");
  return { url, headers, scope, amzDate, signingKey };
}

function signature(method: string, request: Omit<SignedRequest, "signature">, payload: string): string {
  const names = Object.keys(request.headers).sort();
  // S3 сохраняет двойные слеши и кодирует каждый сегмент ровно один раз.
  const path = request.url.pathname.split("/").map((part) => uriEncode(decodeURIComponent(part))).join("/");
  const canonical = [method.toUpperCase(), path, canonicalQuery(request.url.searchParams),
    names.map((name) => `${name}:${request.headers[name]}\n`).join(""), names.join(";"), payload].join("\n");
  return hmac(request.signingKey,
    ["AWS4-HMAC-SHA256", request.amzDate, request.scope, sha256(canonical)].join("\n")).toString("hex");
}

export function signHeaders(input: SignInput): SignedRequest {
  const request = setup(input);
  const payload = input.payloadHash ?? sha256(input.body ?? "");
  request.headers["x-amz-date"] = request.amzDate;
  request.headers["x-amz-content-sha256"] = payload;
  const signedNames = Object.keys(request.headers).sort().join(";");
  const value = signature(input.method, request, payload);
  request.headers.authorization = `AWS4-HMAC-SHA256 Credential=${input.accessKey}/${request.scope}, SignedHeaders=${signedNames}, Signature=${value}`;
  return { ...request, signature: value };
}

export function presign(input: SignInput, expires = 60): SignedRequest {
  const request = setup(input);
  if (input.payloadHash) request.headers["x-amz-content-sha256"] = input.payloadHash;
  for (const [name, value] of Object.entries({
    "X-Amz-Algorithm": "AWS4-HMAC-SHA256", "X-Amz-Credential": `${input.accessKey}/${request.scope}`,
    "X-Amz-Date": request.amzDate, "X-Amz-Expires": String(expires),
    "X-Amz-SignedHeaders": Object.keys(request.headers).sort().join(";"),
  })) request.url.searchParams.set(name, value);
  const value = signature(input.method, request, input.payloadHash ?? "UNSIGNED-PAYLOAD");
  request.url.searchParams.set("X-Amz-Signature", value);
  // URLSearchParams кодирует пробел через '+': отправляем точную AWS-канонизацию.
  request.url.search = canonicalQuery(request.url.searchParams);
  return { ...request, signature: value };
}
