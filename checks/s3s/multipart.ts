import { bytes, check, describe, S3Client, status, xml, type Reply } from "./client";
import { sha256 } from "./sigv4";

function escape(value: string): string {
  return value.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}
async function create(client: S3Client, key: string): Promise<string> {
  const reply = await client.request("POST", key, { query: { uploads: "" } });
  status(reply, 200);
  const id = xml(reply.text, "UploadId");
  check(id, `${describe(reply)}; отсутствует UploadId`);
  client.uploads.set(id, key);
  return id;
}
async function part(client: S3Client, key: string, id: string, number: number, body: Buffer, presigned = false): Promise<string> {
  check(id, "CreateMultipartUpload не дал UploadId");
  const reply = await client.request("PUT", key, { query: { uploadId: id, partNumber: String(number) }, body, presigned });
  status(reply, 200);
  const tag = reply.headers.get("etag") ?? "";
  check(tag, `${describe(reply)}; отсутствует ETag части`);
  return tag;
}
async function complete(client: S3Client, key: string, id: string, tags: string[], headers?: Record<string, string>): Promise<Reply> {
  check(id && tags.length > 0 && [...tags].every(Boolean), "Нет подтверждённых UploadId/ETag для Complete");
  const body = `<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${tags.map((tag, index) =>
    `<Part><PartNumber>${index + 1}</PartNumber><ETag>${escape(tag)}</ETag></Part>`).join("")}</CompleteMultipartUpload>`;
  const reply = await client.request("POST", key, { query: { uploadId: id }, body,
    headers: { "content-type": "application/xml", ...headers } });
  if (reply.status === 200 && !xml(reply.text, "Code") && reply.text.includes("<CompleteMultipartUploadResult"))
    client.uploads.delete(id);
  return reply;
}
function completed(reply: Reply): void {
  status(reply, 200);
  check(!xml(reply.text, "Code") && reply.text.includes("<CompleteMultipartUploadResult"), `${describe(reply)}; Complete содержит ошибку/нет результата`);
}
async function listed(client: S3Client, id: string, key: string): Promise<boolean> {
  const reply = await client.request("GET", undefined, { query: { uploads: "" } });
  status(reply, 200);
  check(reply.text.includes("<ListMultipartUploadsResult"), `${describe(reply)}; неверный XML список загрузок`);
  return [...reply.text.matchAll(/<Upload>([\s\S]*?)<\/Upload>/g)]
    .some((match) => xml(match[1]!, "UploadId") === id && xml(match[1]!, "Key") === key);
}

export async function runMultipart(client: S3Client): Promise<void> {
  const key = client.key("parallel-multipart");
  const first = Buffer.alloc(5 * 1024 * 1024, 0x61);
  const second = Buffer.alloc(1024 * 1024, 0x62);
  const replacement = Buffer.alloc(1024 * 1024, 0x63);
  let id = "";
  const tags: string[] = [];
  await client.run("multipart-create", "multipart", "HTTP 200 и XML UploadId", async () => {
    id = await create(client, key); return "HTTP 200; UploadId получен";
  });
  // Разные части стартуют одновременно; part 2 использует presigned URL.
  await Promise.all([first, second].map((body, index) => client.run(`multipart-parallel-part-${index + 1}`,
    "multipart", `HTTP 200, ETag; ${body.length} bytes${index === 1 ? "; presigned UploadPart" : ""}`, async () => {
      tags[index] = await part(client, key, id, index + 1, body, index === 1);
      return `HTTP 200; ETag получен; ${body.length} bytes`;
    })));
  await client.run("multipart-repeat-part", "multipart", "Повтор части 2 принят; HTTP 200, ETag", async () => {
    tags[1] = await part(client, key, id, 2, second); return "Повтор части 2: HTTP 200";
  });
  await client.run("multipart-replace-part", "multipart", "Замена части 2 принята; HTTP 200, ETag", async () => {
    tags[1] = await part(client, key, id, 2, replacement); return "Замена части 2: HTTP 200";
  });
  await client.run("multipart-list-parts", "multipart", "Ровно части 1/2 с размером 5/1 MiB и последними ETag", async () => {
    check(id, "Нет UploadId");
    const reply = await client.request("GET", key, { query: { uploadId: id } });
    status(reply, 200);
    const parts = [...reply.text.matchAll(/<Part>([\s\S]*?)<\/Part>/g)].map((match) => match[1]!);
    check(parts.length === 2 && [first.length, replacement.length].every((size, index) =>
      Number(xml(parts[index]!, "PartNumber")) === index + 1 && Number(xml(parts[index]!, "Size")) === size
      && xml(parts[index]!, "ETag") === tags[index]), `${describe(reply)}; неверный список/размер/ETag частей`);
    return "Части 1/2, размеры 5242880/1048576 и последние ETag подтверждены";
  });
  await client.run("multipart-list-uploads", "multipart", "UploadId и Key присутствуют вместе в ListMultipartUploads", async () => {
    check(id && await listed(client, id, key), "ListMultipartUploads не содержит свою загрузку");
    return "Загрузка присутствует в XML списке";
  });
  await client.run("multipart-complete", "multipart", "HTTP 200 с CompleteMultipartUploadResult, без вложенной Error", async () => {
    const reply = await complete(client, key, id, tags); completed(reply); return describe(reply);
  });
  await client.run("multipart-byte-integrity", "multipart", "GET: ровно 6 MiB; все bytes и SHA-256 совпадают после замены части", async () => {
    const wanted = Buffer.concat([first, replacement]);
    return bytes(await client.request("GET", key), wanted);
  });
  const target = client.key("aborted-multipart");
  let upload = "";
  await client.run("multipart-abort-setup", "multipart", "Создана отдельная незавершённая загрузка", async () => {
    upload = await create(client, target);
    await part(client, target, upload, 1, Buffer.from("unfinished")); return "Созданы upload и часть 1";
  });
  await client.run("multipart-abort", "multipart", "Abort HTTP 204", async () => {
    check(upload, "Нет UploadId для Abort");
    const reply = await client.request("DELETE", target, { query: { uploadId: upload } });
    status(reply, 204); client.uploads.delete(upload); return describe(reply);
  });
  await client.run("multipart-abort-list-parts", "multipart", "ListParts после Abort: HTTP 404 NoSuchUpload", async () => {
    check(upload, "Нет UploadId для ListParts после Abort");
    const reply = await client.request("GET", target, { query: { uploadId: upload } });
    status(reply, 404, "NoSuchUpload"); return describe(reply);
  });
  await client.run("multipart-abort-list-uploads", "multipart", "ListMultipartUploads не содержит отменённую загрузку", async () => {
    check(upload, "Нет UploadId для проверки отсутствия в списке");
    check(!await listed(client, upload, target), "Отменённая загрузка осталась в ListMultipartUploads");
    return "Отменённой загрузки в списке нет";
  });
  await copyParts(client);
  await conditionalComplete(client);
}

async function copyParts(client: S3Client): Promise<void> {
  const source = client.key("copy-source");
  const target = client.key("copied-multipart");
  const data = Buffer.from("0123456789abcdef".repeat(4096));
  let upload = "";
  let etag = "";
  await client.run("multipart-copy-setup", "multipart-copy", "Независимый source и multipart destination созданы", async () => {
    status(await client.request("PUT", source, { body: data }), 200);
    upload = await create(client, target); return "Source и destination созданы";
  });
  for (const ranged of [false, true]) {
    await client.run(`multipart-upload-part-copy${ranged ? "-range" : ""}`, "multipart-copy",
      "HTTP 200; XML CopyPartResult с ETag", async () => {
      check(upload, "Нет UploadId для UploadPartCopy");
      const reply = await client.request("PUT", target, { query: { uploadId: upload, partNumber: "1" },
        headers: { "x-amz-copy-source": `/compat/${source}`, ...(ranged ? { "x-amz-copy-source-range": "bytes=17-32784" } : {}) } });
      status(reply, 200);
      etag = xml(reply.text, "ETag");
      check(etag && reply.text.includes("<CopyPartResult") && !xml(reply.text, "Code"), describe(reply));
      return "HTTP 200; CopyPartResult и ETag получены";
    });
  }
  await client.run("multipart-copy-complete-integrity", "multipart-copy", "Complete 200; GET равен скопированному диапазону 32768 bytes", async () => {
    completed(await complete(client, target, upload, [etag]));
    return bytes(await client.request("GET", target), data.subarray(17, 32785));
  });
}

async function conditionalComplete(client: S3Client): Promise<void> {
  const original = Buffer.from("existing object before multipart\n");
  const changed = Buffer.from("new object assembled by multipart\n");
  for (const variant of ["match-wrong", "none-existing", "match-correct", "none-absent"] as const) {
    const reject = variant === "match-wrong" || variant === "none-existing";
    await client.run(`multipart-complete-if-${variant}`, "multipart-conditions", reject
      ? "Complete 412 PreconditionFailed; прежние bytes сохранены" : "Complete 200; новые bytes совпадают", async () => {
      const key = client.key(`complete-${variant}`);
      if (variant !== "none-absent") status(await client.request("PUT", key, { body: original }), 200);
      const head = variant !== "none-absent" ? await client.request("HEAD", key) : undefined;
      const currentTag = head?.headers.get("etag");
      if (variant.startsWith("match")) check(currentTag, "Нет ETag для условного Complete");
      const upload = await create(client, key);
      const tag = await part(client, key, upload, 1, changed);
      const headers: Record<string, string> = variant.startsWith("none") ? { "if-none-match": "*" }
        : { "if-match": variant === "match-wrong" ? '"00000000000000000000000000000000"' : currentTag! };
      const reply = await complete(client, key, upload, [tag], headers);
      const read = await client.request("GET", key);
      check(read.status === 200 && read.body.equals(reject ? original : changed),
        `${describe(reply)}; GET ${read.status}; нарушена целостность условного Complete; SHA-256=${sha256(read.body)}`);
      if (reject) status(reply, 412, "PreconditionFailed"); else completed(reply);
      return `${describe(reply)}; ${reject ? "прежние" : "новые"} bytes подтверждены GET`;
    });
  }
}
