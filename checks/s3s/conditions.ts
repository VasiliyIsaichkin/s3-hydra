import { bytes, check, describe, S3Client, status } from "./client";

// AWS GetObject / PutObject: HTTP-условия проверяются по результатам backend.
export async function runConditions(client: S3Client, key: string, data: Buffer): Promise<void> {
  let etag = "";
  let modified = NaN;
  await client.run("conditions-fixture-head", "conditions", "HEAD возвращает ETag и точный размер", async () => {
    const reply = await client.request("HEAD", key);
    status(reply, 200);
    etag = reply.headers.get("etag") ?? "";
    modified = Date.parse(reply.headers.get("last-modified") ?? "");
    check(etag.length > 0 && reply.headers.get("content-length") === String(data.length), describe(reply));
    return `${describe(reply)}; ETag присутствует; Last-Modified=${Number.isFinite(modified) ? "присутствует" : "отсутствует (gap s3s-fs)"}`;
  });
  const wrong = '"00000000000000000000000000000000"';
  const readCases: [string, Record<string, string>, number][] = [
    ["if-match-correct", { "if-match": etag }, 200],
    ["if-match-wrong", { "if-match": wrong }, 412],
    ["if-match-wildcard", { "if-match": "*" }, 200],
    ["if-match-list-match", { "if-match": `${wrong}, ${etag}` }, 200],
    ["if-match-list-miss", { "if-match": `${wrong}, "other"` }, 412],
    ["if-none-match-correct", { "if-none-match": etag }, 304],
    ["if-none-match-wrong", { "if-none-match": wrong }, 200],
    ["if-none-match-wildcard", { "if-none-match": "*" }, 304],
    ["if-none-match-list-match", { "if-none-match": `${wrong}, ${etag}` }, 304],
    ["if-none-match-list-miss", { "if-none-match": `${wrong}, "other"` }, 200],
  ];
  for (const [id, headers, expected] of readCases) {
    await client.run(`conditions-get-${id}`, "conditions", `HTTP ${expected}; корректные bytes / пустой 304 / XML 412`, async () => {
      check(etag, "Не получен ETag исходного объекта");
      const reply = await client.request("GET", key, { headers });
      if (expected === 200) return bytes(reply, data);
      status(reply, expected, expected === 412 ? "PreconditionFailed" : undefined);
      if (expected === 304) check(reply.body.length === 0, describe(reply));
      return describe(reply);
    });
  }
  const before = new Date(Number.isFinite(modified) ? modified - 60_000 : 0).toUTCString();
  const after = new Date(Number.isFinite(modified) ? modified + 60_000 : Date.now() + 86_400_000).toUTCString();
  const dateCases: [string, Record<string, string>, number, boolean][] = [
    ["modified-since-before", { "if-modified-since": before }, 200, true],
    ["modified-since-after", { "if-modified-since": after }, 304, true],
    ["unmodified-since-before", { "if-unmodified-since": before }, 412, true],
    ["unmodified-since-after", { "if-unmodified-since": after }, 200, true],
    ["modified-since-invalid", { "if-modified-since": "not-an-http-date" }, 200, false],
    ["unmodified-since-invalid", { "if-unmodified-since": "not-an-http-date" }, 200, false],
    ["if-match-over-date", { "if-match": etag, "if-unmodified-since": before }, 200, true],
    ["if-none-match-over-date", { "if-none-match": etag, "if-modified-since": before }, 304, true],
  ];
  for (const [id, headers, expected, requiresDate] of dateCases) {
    await client.run(`conditions-get-${id}`, "conditions-date", `HTTP ${expected}; некорректная дата игнорируется`, async () => {
      const reply = await client.request("GET", key, { headers });
      const gap = !Number.isFinite(modified) && requiresDate ? "; backend gap s3s-fs: нет Last-Modified" : "";
      // Запрос выполнен даже при отсутствии времени: наблюдение сохранено как backend gap.
      check(!gap, `${describe(reply)}${gap}`);
      if (expected === 200) return bytes(reply, data);
      status(reply, expected, expected === 412 ? "PreconditionFailed" : undefined);
      if (expected === 304) check(reply.body.length === 0, describe(reply));
      return describe(reply);
    });
  }
  for (const variant of ["match-correct", "match-wrong", "match-wildcard", "none-existing", "none-absent"] as const) {
    const reject = variant === "match-wrong" || variant === "none-existing";
    await client.run(`conditions-put-${variant}`, "conditions-write", reject
      ? "HTTP 412 PreconditionFailed; прежние bytes сохранены" : "HTTP 200; новые bytes сохранены", async () => {
      const target = client.key(`put-${variant}`);
      if (variant !== "none-absent") status(await client.request("PUT", target, { body: data }), 200);
      const initial = variant !== "none-absent" ? await client.request("HEAD", target) : undefined;
      const actualTag = initial?.headers.get("etag");
      if (variant.startsWith("match")) check(actualTag, "HEAD не вернул ETag для условного PUT");
      const headers: Record<string, string> = variant.startsWith("none") ? { "if-none-match": "*" }
        : { "if-match": variant === "match-wrong" ? wrong : variant === "match-wildcard" ? "*" : actualTag! };
      const replacement = Buffer.from("replacement data from conditional PUT\n");
      const reply = await client.request("PUT", target, { headers, body: replacement });
      const read = await client.request("GET", target);
      check(read.status === 200 && read.body.equals(reject ? data : replacement),
        `${describe(reply)}; GET ${read.status}; ${reject ? "прежние байты повреждены" : "новые байты не совпали"}`);
      status(reply, reject ? 412 : 200, reject ? "PreconditionFailed" : undefined);
      return `${describe(reply)}; ${reject ? "прежние" : "новые"} bytes подтверждены GET`;
    });
  }
}
