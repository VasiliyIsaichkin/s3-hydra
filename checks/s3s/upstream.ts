import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { copyFile, mkdir, open, readdir, readFile, readlink, realpath, rm, writeFile } from "node:fs/promises";
import path from "node:path";

export const base = path.resolve(import.meta.dir, "../../.local/s3s");
export const versions = [
  { label: "release", sha: "b21ba206155fcf9697bca977297ae6bc6c7b6445", archive: "4ed8aa2d13ba836abf9c558bb087f124e0e51c3b2caf1ad6b3777be2947a31f6" },
  { label: "current", sha: "2465a82c5f072f5537c7b4221f047b772511ab37", archive: "64c5668b81fd29ac6313ef5ceafcd5ac95d0762f3fd55fbb13ae334c11945109" },
] as const;

type Step = { label: string; name: string; command: string[]; exitCode: number; elapsedMs: number; log: string; summaries: string[] };
export async function harnessHashes(): Promise<Record<string, string>> {
  const hashes: Record<string, string> = {};
  for (const file of (await readdir(import.meta.dir)).filter(file => file.endsWith(".ts")).sort())
    hashes[`checks/s3s/${file}`] = createHash("sha256").update(await readFile(path.join(import.meta.dir, file))).digest("hex");
  return hashes;
}
export async function removeOwnedDirectory(directory: string, parent: string): Promise<void> {
  const target = await realpath(directory);
  const boundary = await realpath(parent);
  if (!target.startsWith(boundary + path.sep)) throw new Error("Отказ удаления вне каталога временных данных");
  await rm(target, { recursive: true });
}
const environment = {
  ...process.env,
  CARGO_TARGET_DIR: path.join(base, "target"),
  CARGO_BUILD_JOBS: "4",
  CARGO_PROFILE_DEV_DEBUG: "0",
  CARGO_PROFILE_TEST_DEBUG: "0",
  CARGO_INCREMENTAL: "0",
};

async function fingerprint(directory: string): Promise<string> {
  const hash = createHash("sha256");
  async function visit(relative: string): Promise<void> {
    const entries = await readdir(path.join(directory, relative), { withFileTypes: true });
    for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name, "en"))) {
      if (entry.name === "target" || entry.name === ".git") continue;
      const child = path.join(relative, entry.name);
      if (entry.isSymbolicLink()) { hash.update(child.replaceAll("\\", "/")); hash.update(await readlink(path.join(directory, child))); }
      else if (entry.isDirectory()) await visit(child);
      else { hash.update(child.replaceAll("\\", "/")); hash.update(await readFile(path.join(directory, child))); }
    }
  }
  await visit("");
  return hash.digest("hex");
}

async function prepare(version: (typeof versions)[number]): Promise<string> {
  await mkdir(base, { recursive: true });
  const archive = path.join(base, `${version.label}.tar.gz`);
  if (!(await Bun.file(archive).exists())) {
    const response = await fetch(`https://codeload.github.com/s3s-project/s3s/tar.gz/${version.sha}`, { signal: AbortSignal.timeout(60_000) });
    if (!response.ok) throw new Error(`Архив ${version.label}: HTTP ${response.status}`);
    await writeFile(archive, new Uint8Array(await response.arrayBuffer()));
  }
  const digest = createHash("sha256").update(await readFile(archive)).digest("hex");
  if (digest !== version.archive) throw new Error(`Не совпал SHA-256 архива ${version.label}`);
  const directory = path.join(base, version.label);
  if (!(await Bun.file(path.join(directory, "Cargo.toml")).exists())) {
    await mkdir(directory, { recursive: true });
    const extract = Bun.spawn(["tar", "-xzf", archive, "--strip-components=1", "-C", directory], { stdout: "inherit", stderr: "inherit" });
    if (await extract.exited) throw new Error(`Ошибка распаковки ${version.label}`);
  }
  return directory;
}

async function step(label: string, directory: string, name: string, command: string[]): Promise<Step> {
  await mkdir(path.join(base, "logs"), { recursive: true });
  const log = path.join(base, "logs", `${label}-${name}.log`);
  const output = await open(log, "w");
  const start = performance.now();
  console.log(JSON.stringify({ label, step: name, command, log }));
  const process = Bun.spawn(command, { cwd: directory, env: environment, stdout: output.fd, stderr: output.fd });
  await output.close();
  const exitCode = await process.exited;
  const text = await readFile(log, "utf8");
  const summaries = text.split(/\r?\n/).filter(line => /test result:|^PASSED|^FAILED|Finished|^error:/.test(line)).slice(-80);
  const result = { label, name, command, exitCode, elapsedMs: Math.round(performance.now() - start), log, summaries };
  console.log(JSON.stringify(result));
  return result;
}

if (import.meta.main) {
  const selected = process.argv[2];
  if (selected && !versions.some(version => version.label === selected)) throw new Error("Версия должна быть release или current");
  await mkdir(path.join(base, "results"), { recursive: true });
  for (const version of versions.filter(value => !selected || value.label === selected)) {
    const harnessBefore = await harnessHashes();
    const directory = await prepare(version);
    const before = await fingerprint(directory);
    const steps: Step[] = [];
    let binarySha256: string | undefined;
    steps.push(await step(version.label, directory, "adapter", ["cargo", "test", "--locked", "-p", "s3s", "--tests", "-p", "s3s-sigv4"]));
    steps.push(await step(version.label, directory, "build", ["cargo", "build", "--locked", "-p", "s3s-fs", "--features", "binary", "--bin", "s3s-fs"]));
    if (steps.at(-1)?.exitCode === 0) {
      await mkdir(path.join(base, "bin"), { recursive: true });
      const suffix = process.platform === "win32" ? ".exe" : "";
      const binary = path.join(base, "bin", `${version.label}${suffix}`);
      await copyFile(path.join(base, "target", "debug", `s3s-fs${suffix}`), binary);
      binarySha256 = createHash("sha256").update(await readFile(binary)).digest("hex");
    }
    steps.push(await step(version.label, directory, "filesystem", ["cargo", "test", "--locked", "-p", "s3s-fs", "--test", "aws", "--", "--filter", "Multipart|Conditional"]));
    const fixtures = path.join(base, "target", "tmp", "s3s-fs-tests-aws");
    if (existsSync(fixtures)) await removeOwnedDirectory(fixtures, path.join(base, "target", "tmp"));
    const after = await fingerprint(directory);
    const harnessUnchanged = JSON.stringify(harnessBefore) === JSON.stringify(await harnessHashes());
    const result = { ...version, sourceBefore: before, sourceAfter: after, sourceUnchanged: before === after,
      fixturesRemoved: !existsSync(fixtures), binarySha256, harnessHashes: harnessBefore, harnessUnchanged, steps };
    await writeFile(path.join(base, "results", `${version.label}-upstream.json`), JSON.stringify(result, null, 2) + "\n");
    if (!harnessUnchanged || before !== after || steps.some(item => item.exitCode !== 0)) process.exitCode = 1;
  }
}
