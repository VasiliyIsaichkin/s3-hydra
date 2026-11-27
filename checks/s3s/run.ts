import { mkdir, mkdtemp, open, readFile, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { createHash } from "node:crypto";
import path from "node:path";
import { runProbes, type ProbeResult } from "./probes.ts";
import { base, versions, removeOwnedDirectory, harnessHashes } from "./upstream.ts";

// Публичные синтетические fixtures: не облачные ключи и не секреты пользователя.
const accessKey = "S3SCOMPATTEST";
const secretKey = "LOCAL-TEST-ONLY-NOT-A-CLOUD-KEY";

function freePort(): number {
  const reservation = Bun.listen({ hostname: "127.0.0.1", port: 0, socket: { data() {} } });
  const port = reservation.port;
  reservation.stop(true);
  return port;
}

async function waitForServer(endpoint: string, child: Bun.Subprocess): Promise<void> {
  const deadline = performance.now() + 15_000;
  while (performance.now() < deadline) {
    if (child.exitCode !== null) throw new Error(`Тестовый сервер завершился: ${child.exitCode}`);
    try {
      const options: RequestInit & { proxy: string } = { signal: AbortSignal.timeout(400), proxy: "", redirect: "error" };
      const response = await fetch(endpoint, options);
      await response.arrayBuffer();
      return;
    } catch { await Bun.sleep(100); }
  }
  throw new Error("Тестовый сервер не начал отвечать за 15 секунд");
}

const selected = process.argv[2];
if (selected && !versions.some(version => version.label === selected)) throw new Error("Версия должна быть release или current");
const temporary = path.join(base, "tmp");
await mkdir(temporary, { recursive: true });
await mkdir(path.join(base, "logs"), { recursive: true });
await mkdir(path.join(base, "results"), { recursive: true });

for (const version of versions.filter(value => !selected || value.label === selected)) {
  const harnessBefore = await harnessHashes();
  const executable = path.join(base, "bin", version.label + (process.platform === "win32" ? ".exe" : ""));
  if (!(await Bun.file(executable).exists())) throw new Error(`Нет ${executable}; сначала выполнить check:upstream`);
  const binarySha256 = createHash("sha256").update(await readFile(executable)).digest("hex");
  const directory = await mkdtemp(path.join(temporary, version.label + "-"));
  const endpoint = `http://127.0.0.1:${freePort()}`;
  const output = await open(path.join(base, "logs", `${version.label}-server.log`), "w");
  const child = Bun.spawn([executable, "--host", "127.0.0.1", "--port", new URL(endpoint).port,
    "--access-key", accessKey, "--secret-key", secretKey, directory], {
    env: { ...process.env, RUST_LOG: "warn" }, stdout: output.fd, stderr: output.fd,
  });
  await output.close();
  let results: ProbeResult[] = [];
  let error: string | undefined;
  let exitCode: number | undefined;
  try {
    await waitForServer(endpoint, child);
    results = await runProbes(endpoint, accessKey, secretKey);
    if (results.length === 0) error = "Не выполнено ни одной HTTP-пробы";
  } catch (failure) {
    error = failure instanceof Error ? failure.message : String(failure);
  } finally {
    if (child.exitCode === null) child.kill();
    exitCode = await child.exited;
    await removeOwnedDirectory(directory, temporary);
  }
  const passed = results.filter(result => result.status === "pass").length;
  const harnessUnchanged = JSON.stringify(harnessBefore) === JSON.stringify(await harnessHashes());
  const binaryUnchanged = binarySha256 === createHash("sha256").update(await readFile(executable)).digest("hex");
  const result = { label: version.label, sha: version.sha, endpoint, serverPid: child.pid,
    serverStopped: exitCode !== undefined, serverExitCode: exitCode, serverSignal: child.signalCode,
    temporaryRemoved: !existsSync(directory), harnessHashes: harnessBefore, harnessUnchanged, binarySha256, binaryUnchanged,
    passed, failed: results.length - passed, error, results };
  const file = path.join(base, "results", `${version.label}-http.json`);
  await writeFile(file, JSON.stringify(result, null, 2) + "\n");
  console.log(JSON.stringify({ label: version.label, passed, failed: result.failed, error, file }));
  if (error || result.failed || !harnessUnchanged || !binaryUnchanged) process.exitCode = 1;
}
