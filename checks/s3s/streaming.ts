import { createHash } from "node:crypto";
import { bytes, check, describe, S3Client, status, type Reply } from "./client";
import { hmac, sha256, type SignedRequest } from "./sigv4";

export function encodeChunks(data: Buffer, seed: SignedRequest, chunkSize = 65536,
  trailers?: Record<string, string>): Buffer {
  check(chunkSize >= 8192 && data.length <= 7 * 1024 * 1024, "Некорректный размер aws-chunked пробы");
  let previous = seed.signature;
  const output: Buffer[] = [];
  for (let offset = 0; offset < data.length; offset += chunkSize) {
    const chunk = data.subarray(offset, offset + chunkSize);
    previous = hmac(seed.signingKey, ["AWS4-HMAC-SHA256-PAYLOAD", seed.amzDate, seed.scope,
      previous, sha256(""), sha256(chunk)].join("\n")).toString("hex");
    output.push(Buffer.from(`${chunk.length.toString(16)};chunk-signature=${previous}\r\n`), chunk, Buffer.from("\r\n"));
  }
  previous = hmac(seed.signingKey, ["AWS4-HMAC-SHA256-PAYLOAD", seed.amzDate, seed.scope,
    previous, sha256(""), sha256("")].join("\n")).toString("hex");
  output.push(Buffer.from(`0;chunk-signature=${previous}\r\n`));
  if (trailers) {
    const canonical = Object.entries(trailers).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
      .map(([name, value]) => `${name}:${value}\n`).join("");
    const trailerSignature = hmac(seed.signingKey,
      ["AWS4-HMAC-SHA256-TRAILER", seed.amzDate, seed.scope, previous, sha256(canonical)].join("\n")).toString("hex");
    output.push(Buffer.from(canonical.replace(/\n/g, "\r\n")),
      Buffer.from(`x-amz-trailer-signature:${trailerSignature}\r\n`));
  }
  output.push(Buffer.from("\r\n"));
  return Buffer.concat(output);
}

export async function runStreaming(client: S3Client): Promise<void> {
  const data = Buffer.alloc(65536 + 1024, 0x61);
  for (const variant of ["valid", "corrupt-chunk", "signed-trailer", "corrupt-trailer", "presigned"] as const) {
    let read: Reply | undefined;
    await client.run(`streaming-${variant}`, "sigv4-streaming",
      variant.startsWith("corrupt") ? "Ошибка S3, повреждённый поток не сохранён" : "HTTP 200 и точные decoded bytes после GET",
      async () => {
        const key = client.key(`stream-${variant}`);
        const trailer = variant.includes("trailer");
        const request = client.signed("PUT", key, {
          presigned: variant === "presigned",
          payloadHash: `STREAMING-AWS4-HMAC-SHA256-PAYLOAD${trailer ? "-TRAILER" : ""}`,
          headers: { "content-encoding": "aws-chunked", "x-amz-decoded-content-length": String(data.length),
            ...(trailer ? { "x-amz-trailer": "x-amz-checksum-sha256" } : {}) },
        });
        const body = encodeChunks(data, request, 65536,
          trailer ? { "x-amz-checksum-sha256": createHash("sha256").update(data).digest("base64") } : undefined);
        if (variant === "corrupt-chunk") {
          const offset = body.indexOf("\r\n") + 2;
          body[offset] = body[offset]! ^ 1;
        }
        if (variant === "corrupt-trailer") {
          const offset = body.indexOf("x-amz-checksum-sha256:") + "x-amz-checksum-sha256:".length;
          body[offset] = body[offset] === 65 ? 66 : 65;
        }
        // Content-Length не подписан; полная длина wire body известна и конечна.
        request.headers["content-length"] = String(body.length);
        const reply = await client.send("PUT", request, body);
        read = await client.request("GET", key);
        if (variant.startsWith("corrupt")) {
          check([400, 403].includes(reply.status), describe(reply));
          check(["SignatureDoesNotMatch", "XAmzContentSHA256Mismatch", "BadDigest"].some((code) => reply.text.includes(`<Code>${code}</Code>`)), describe(reply));
          status(read, 404, "NoSuchKey");
          return `${describe(reply)}; объект отсутствует`;
        }
        status(reply, 200);
        return bytes(read, data);
      });
    if (variant === "valid" || variant === "signed-trailer") await client.run(`streaming-${variant}-content-encoding`,
      "streaming-metadata", "GET не возвращает служебный aws-chunked в Content-Encoding", async () => {
        check(read, "GET после потока не выполнен"); status(read, 200);
        check(!read.headers.get("content-encoding")?.split(",").map((x) => x.trim()).includes("aws-chunked"),
          "HTTP 200; GET сохранил служебное Content-Encoding: aws-chunked");
        return "GET не содержит служебный aws-chunked";
      });
  }
}
