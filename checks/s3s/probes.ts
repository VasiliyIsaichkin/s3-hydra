import { bytes, check, describe, S3Client, status, xml, type ProbeResult, type Reply } from "./client";
import { sha256 } from "./sigv4";
import { runConditions } from "./conditions";
import { runMultipart } from "./multipart";
import { runStreaming } from "./streaming";
export type { ProbeResult } from "./client";

async function authentication(client: S3Client, key: string, data: Buffer): Promise<void> {
  await client.run("sigv4-valid", "sigv4", "Корректная header auth: HTTP 200 и точные байты",
    async () => bytes(await client.request("GET", key), data));
  for (const mutation of ["key", "query", "signed-header", "access-key"] as const) {
    await client.run(`sigv4-tampered-${mutation}`, "sigv4", "HTTP 403 с соответствующей S3 XML ошибкой", async () => {
      const signed = client.signed("GET", key, {
        headers: { "x-amz-meta-probe": "before" }, query: { "response-content-type": "text/plain" },
        ...(mutation === "access-key" ? { accessKey: "INVALID-LOCAL-TEST-KEY" } : {}),
      });
      if (mutation === "key") signed.url.pathname += ".changed";
      if (mutation === "query") signed.url.searchParams.set("response-content-type", "application/json");
      if (mutation === "signed-header") signed.headers["x-amz-meta-probe"] = "after";
      const reply = await client.send("GET", signed);
      status(reply, 403, mutation === "access-key" ? "InvalidAccessKeyId" : "SignatureDoesNotMatch");
      return describe(reply);
    });
  }
  let rejected: Reply | undefined;
  await client.run("sigv4-tampered-body", "sigv4", "HTTP 400; объект не сохранён (GET 404)", async () => {
    const target = client.key("body-integrity");
    const signed = client.signed("PUT", target, { body: "original" });
    const reply = rejected = await client.send("PUT", signed, "tampered");
    const read = await client.request("GET", target);
    status(reply, 400);
    status(read, 404, "NoSuchKey");
    return `${describe(reply)}; объект отсутствует`;
  });
  await client.run("sigv4-tampered-body-xml-code", "s3-error-code", "S3 XML Code=XAmzContentSHA256Mismatch", async () => {
    check(rejected, "Ответ на повреждённый payload не получен");
    status(rejected, 400, "XAmzContentSHA256Mismatch"); return describe(rejected);
  });
}

async function presigned(client: S3Client, key: string, data: Buffer): Promise<void> {
  await client.run("presigned-get", "presigned", "HTTP 200 и точные байты", async () =>
    bytes(await client.request("GET", key, { presigned: true }), data));
  await client.run("presigned-put", "presigned", "PUT HTTP 200; GET возвращает исходные байты", async () => {
    const target = client.key("presigned-put");
    status(await client.request("PUT", target, { body: data, presigned: true }), 200);
    return bytes(await client.request("GET", target), data);
  });
  for (const variant of ["expired", "query-modified"] as const) {
    await client.run(`presigned-${variant}`, "presigned", "HTTP 403 с S3 XML ошибкой", async () => {
      const request = client.signed("GET", key, { presigned: true, query: { "response-content-type": "text/plain" },
        ...(variant === "expired" ? { time: new Date(Date.now() - 7_200_000), expires: 1 } : {}) });
      if (variant === "query-modified") request.url.searchParams.set("response-content-type", "application/json");
      const reply = await client.send("GET", request);
      status(reply, 403, variant === "expired" ? "AccessDenied" : "SignatureDoesNotMatch");
      return describe(reply);
    });
  }
  for (const variant of ["expired", "query-modified"] as const) {
    const wantedCode = variant === "expired" ? "AccessDenied" : "SignatureDoesNotMatch";
    await client.run(`presigned-put-${variant}`, "presigned", `PUT 403 ${wantedCode}; GET 404 NoSuchKey`, async () => {
      const target = client.key(`presigned-put-${variant}`);
      const request = client.signed("PUT", target, { presigned: true, body: data,
        ...(variant === "expired" ? { time: new Date(Date.now() - 7_200_000), expires: 1 } : {}) });
      if (variant === "query-modified") request.url.searchParams.set("X-Amz-Expires", "61");
      const reply = await client.send("PUT", request, data);
      const read = await client.request("GET", target);
      const actual = `${describe(reply)}; GET после PUT: ${describe(read)}`;
      check(reply.status === 403 && xml(reply.text, "Code") === wantedCode
        && read.status === 404 && xml(read.text, "Code") === "NoSuchKey", actual);
      return actual;
    });
  }
  for (const variant of ["valid", "altered-digest", "altered-body"] as const) {
    let rejected: Reply | undefined;
    await client.run(`presigned-declared-sha256-${variant}`, "presigned-payload", variant === "valid"
      ? "Подписанный SHA-256 payload: PUT 200 и точные bytes" : "Повреждение отвергнуто; объект отсутствует", async () => {
      const target = client.key(`presigned-digest-${variant}`);
      const request = client.signed("PUT", target, { body: data, presigned: true, payloadHash: sha256(data) });
      if (variant === "altered-digest") request.headers["x-amz-content-sha256"] = "0".repeat(64);
      const reply = rejected = await client.send("PUT", request, variant === "altered-body" ? Buffer.alloc(data.length, 120) : data);
      const read = await client.request("GET", target);
      if (variant === "valid") { status(reply, 200); return bytes(read, data); }
      status(reply, variant === "altered-body" ? 400 : 403, variant === "altered-digest" ? "SignatureDoesNotMatch" : undefined);
      status(read, 404, "NoSuchKey");
      return `${describe(reply)}; объект отсутствует`;
    });
    if (variant === "altered-body") await client.run("presigned-declared-sha256-altered-body-xml-code", "s3-error-code",
      "S3 XML Code=XAmzContentSHA256Mismatch", async () => {
        check(rejected, "Ответ на повреждённый payload не получен");
        status(rejected, 400, "XAmzContentSHA256Mismatch"); return describe(rejected);
      });
  }
}

async function ranges(client: S3Client, key: string, data: Buffer): Promise<void> {
  for (const [id, header, start, end] of [
    ["closed", "bytes=2-8", 2, 8], ["open", "bytes=9-", 9, data.length - 1],
    ["suffix", "bytes=-7", data.length - 7, data.length - 1],
  ] as const) {
    await client.run(`range-${id}`, "range", "HTTP 206; точные bytes, Content-Length и Content-Range", async () => {
      const reply = await client.request("GET", key, { headers: { range: header } });
      const observed = bytes(reply, data.subarray(start, end + 1), 206);
      check(reply.headers.get("content-range") === `bytes ${start}-${end}/${data.length}`, describe(reply));
      return observed;
    });
  }
  await client.run("range-unsatisfiable", "range", "HTTP 416 InvalidRange", async () => {
    const reply = await client.request("GET", key, { headers: { range: `bytes=${data.length + 1}-` } });
    status(reply, 416, "InvalidRange"); return describe(reply);
  });
  for (const [id, header] of [["unsupported-unit", "items=0-3"], ["multiple", "bytes=0-1,4-5"],
    ["malformed", "bytes=not-a-range"], ["inverted", "bytes=8-2"]] as const) {
    await client.run(`range-ignored-${id}`, "range", "Range игнорируется: HTTP 200, полные bytes, нет Content-Range", async () => {
      const reply = await client.request("GET", key, { headers: { range: header } });
      const observed = bytes(reply, data);
      check(!reply.headers.has("content-range"), describe(reply)); return observed;
    });
  }
  // https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html — допустимый Range меняет только ContentLength.
  await client.run("head-range", "range-head", "HEAD Range: HTTP 200, Content-Length 7, без body", async () => {
    const reply = await client.request("HEAD", key, { headers: { range: "bytes=2-8" } });
    const length = reply.headers.get("content-length") ?? "—";
    const actual = `${describe(reply)}; Content-Length=${/^\d+$/.test(length) ? length : "отсутствует/некорректен"}`;
    check(reply.status === 200 && reply.body.length === 0 && length === "7", actual); return actual;
  });
}

export async function runProbes(endpoint: string, accessKey: string, secretKey: string): Promise<ProbeResult[]> {
  const client = new S3Client(endpoint, accessKey, secretKey);
  const key = client.key("sample");
  const data = Buffer.from("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ\n");
  try {
    const ready = await client.run("bootstrap", "setup", "Локальный bucket compat, PUT/GET fixture с точными bytes", async () => {
      status(await client.request("PUT"), 200);
      status(await client.request("PUT", key, { body: data }), 200);
      return bytes(await client.request("GET", key), data);
    });
    if (!ready) return client.results;
    await authentication(client, key, data);
    await presigned(client, key, data);
    await runStreaming(client);
    await ranges(client, key, data);
    await runConditions(client, key, data);
    await runMultipart(client);
    return client.results;
  } finally { await client.cleanup(); }
}
