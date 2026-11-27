import { expect, test } from "bun:test";
import { canonicalQuery, presign, signHeaders } from "./sigv4";
import { localEndpoint, S3Client } from "./client";
import { encodeChunks } from "./streaming";

// Публичные примеры AWS, не действующие credentials.
const example = {
  accessKey: "AKIAIOSFODNN7EXAMPLE",
  secretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
  time: new Date("2013-05-24T00:00:00Z"),
};

test("SigV4 совпадает с опубликованной AWS подписью GET Object", () => {
  // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sig-v4-header-based-auth.html
  const signed = signHeaders({ ...example, method: "GET",
    url: "https://examplebucket.s3.amazonaws.com/test.txt", headers: { range: "bytes=0-9" } });
  expect(signed.signature).toBe("f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41");
});

test("aws-chunked совпадает с цепочкой подписей из примера AWS", () => {
  // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-streaming.html
  const seed = signHeaders({ ...example, method: "PUT", url: "https://s3.amazonaws.com/examplebucket/chunkObject.txt",
    payloadHash: "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", headers: {
      "content-encoding": "aws-chunked", "content-length": "66824", "x-amz-decoded-content-length": "66560",
      "x-amz-storage-class": "REDUCED_REDUNDANCY",
    } });
  expect(seed.signature).toBe("4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9");
  const body = encodeChunks(Buffer.alloc(66560, 97), seed, 65536).toString();
  expect(body).toStartWith("10000;chunk-signature=ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648\r\n");
  expect(body).toContain("400;chunk-signature=0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497\r\n");
  expect(body).toEndWith("0;chunk-signature=b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9\r\n\r\n");
  expect(Buffer.byteLength(body)).toBe(66824);
});

test("подпись trailing header совпадает с опубликованным примером AWS", () => {
  // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-streaming-trailers.html
  const seed = signHeaders({ ...example, method: "PUT", url: "https://s3.amazonaws.com/" });
  seed.signature = "106e2a8a18243abcf37539882f36619c00e2dfc72633413f02d3b74544bfeb8e";
  const body = encodeChunks(Buffer.alloc(66560, 97), seed, 65536,
    { "x-amz-checksum-crc32c": "sOO8/Q==" }).toString();
  expect(body).toContain("x-amz-trailer-signature:d81f82fc3505edab99d459891051a732e8730629a2e4a59689829ca17fe2e435\r\n");
  expect(Buffer.byteLength(body)).toBe(66946);
});

test("HTTP-пробы отвергают внешние адреса, credentials, paths и redirect targets", () => {
  for (const endpoint of ["https://127.0.0.1:9000", "http://s3.amazonaws.com", "http://127.0.0.2:9000",
    "http://127.0.0.1:9000/path", "http://user:pass@127.0.0.1:9000", "http://127.0.0.1:9000/?x=1"])
    expect(() => localEndpoint(endpoint)).toThrow();
  expect(localEndpoint("http://localhost:9000").hostname).toBe("127.0.0.1");
});

test("presigned URL совпадает с опубликованной AWS подписью", () => {
  // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-query-string-auth.html
  const signed = presign({ ...example, method: "GET",
    url: "https://examplebucket.s3.amazonaws.com/test.txt" }, 86400);
  expect(signed.url.searchParams.get("X-Amz-Signature"))
    .toBe("aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
});

test("подписанный payload и URL encoding совпадают с примером AWS PUT Object", () => {
  // Тот же официальный источник header auth: другое тело, URL и набор заголовков.
  const request = signHeaders({ ...example, method: "PUT",
    url: "https://examplebucket.s3.amazonaws.com/test$file.text", body: "Welcome to Amazon S3.",
    headers: { date: "Fri, 24 May 2013 00:00:00 GMT", "x-amz-storage-class": "REDUCED_REDUNDANCY" } });
  expect(request.signature).toBe("98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd");
});

test("каноническая query сохраняет повторы, кодирует пробелы и сортирует encoded bytes", () => {
  const query = new URLSearchParams([["z", "! +"], ["a", "2"], ["a", "1"], ["é", "/"], ["uploads", ""]]);
  expect(canonicalQuery(query)).toBe("%C3%A9=%2F&a=1&a=2&uploads=&z=%21%20%2B");
});

test("ошибка транспорта не раскрывает presigned URL и не следует redirect", async () => {
  let followed = 0;
  const destination = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch() { followed++; return new Response("unexpected"); } });
  const source = Bun.serve({ hostname: "127.0.0.1", port: 0,
    fetch() { return new Response(null, { status: 307, headers: { location: `${destination.url}compat/file` } }); } });
  try {
    const client = new S3Client(source.url.href, "PUBLIC-LOCAL-ACCESS-FIXTURE", "PUBLIC-LOCAL-SECRET-FIXTURE");
    await client.run("redirect", "safety", "redirect запрещён", async () => {
      await client.request("GET", "sample.bin", { presigned: true });
    });
    expect(client.results[0]?.status).toBe("fail");
    expect(followed).toBe(0);
    expect(JSON.stringify(client.results)).not.toMatch(/X-Amz|PUBLIC-LOCAL|http:/);
    await client.run("exception", "safety", "текст исключения скрыт", async () => {
      throw new Error("X-Amz-Signature=PRIVATE; PUBLIC-LOCAL-SECRET-FIXTURE");
    });
    expect(JSON.stringify(client.results)).not.toMatch(/X-Amz|PUBLIC-LOCAL|PRIVATE/);
  } finally { await source.stop(true); await destination.stop(true); }
});
