import { expect, test } from 'bun:test';
import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { access, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { newSecrets, secrets } from './fixtures';
import { binaries, createManifest, labBase, root, type Manifest, type ProcessRecord } from './model';
import { safeRunPath } from './ownership';
import { cleanup, down } from './resources';
import { stopOwnedChildren } from './shutdown';
import { docker, freePorts, identity, labelArgs, protect, saveManifest } from './system';

async function fixture(mode: string, name: string, env?: NodeJS.ProcessEnv) {
	const child = spawn(process.execPath, [join(import.meta.dir, 'test-fixtures/child.ts'), mode], {
		windowsHide : true,
		stdio       : ['pipe', 'pipe', 'pipe', 'ipc'],
		env         : { ...process.env, ...env },
	});

	await new Promise<void>((resolve, reject) => {
		const timeout = setTimeout(() => reject(new Error('fixture_start_timeout')), 5000);

		child.once('error', (error) => {
			clearTimeout(timeout);
			reject(error);
		});

		child.stdout!.once('data', () => {
			clearTimeout(timeout);
			resolve();
		});
	});

	const record: ProcessRecord = { ...(await identity(child.pid!))!, name };

	child.on('exit', (code) => {
		record.exitCode = code;
	});

	return { child, record };
}

async function release(child: ChildProcess) {
	if (child.exitCode !== null || child.signalCode !== null) return;

	const exited = once(child, 'exit');

	child.kill('SIGKILL');
	await exited;
}

async function localManifest(): Promise<Manifest> {
	const manifest = createManifest('smoke', 42);

	await mkdir(labBase, { recursive: true });
	await mkdir(manifest.directory);
	await protect(join(manifest.directory, 'private'));
	await saveManifest(manifest);
	await newSecrets(manifest);

	return manifest;
}

async function cli(args: string[]) {
	const child = Bun.spawn([process.execPath, join(root, 'tools/lab/cli.ts'), ...args], {
		cwd         : root,
		stdin       : 'ignore',
		stdout      : 'pipe',
		stderr      : 'pipe',
		windowsHide : true,
		timeout     : 60000,
	});
	const [out, error, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

	return { code, out, error };
}

test('down не объявляет stopped после исчезновения coordinator с живым child', async () => {
	const manifest = await localManifest();
	manifest.volumes = [];
	manifest.containers = [];
	manifest.networks = [];
	manifest.ports.control = (await freePorts(1))[0];

	const token = (await secrets(manifest)).controlToken;
	const coordinator = await fixture('coordinator-fails', 'coordinator', {
		HYDRA_LAB_TEST_CONTROL_PORT  : String(manifest.ports.control),
		HYDRA_LAB_TEST_CONTROL_TOKEN : token,
	});
	const hydra = await fixture('hold', 'hydra-0');
	const originalBinary = binaries.hydra;
	binaries.hydra = process.execPath;

	try {
		manifest.status = 'running';
		manifest.processes = [coordinator.record, hydra.record];

		await saveManifest(manifest);
		await expect(down(manifest)).rejects.toThrow('shutdown');
		expect(JSON.parse(await readFile(join(manifest.directory, 'manifest.json'), 'utf8')).status).not.toBe('stopped');
		expect(hydra.child.exitCode).toBeNull();
	} finally {
		await release(coordinator.child);
		await release(hydra.child);
		binaries.hydra = originalBinary;

		await rm(await safeRunPath(labBase, manifest.runId, true), { recursive: true });
	}
}, 30000);

test('failed PKI с TLS volume и отсутствующим doctor очищается официальным CLI', async () => {
	const manifest = await localManifest();
	const volume = manifest.volumes.find((item) => item.role === 'tls')!.name;
	const resultDirectory = join(root, '.local/results', manifest.runId);

	try {
		await docker(['volume', 'create', ...labelArgs(manifest.runId), volume]);

		await expect(
			docker([
				'run',
				'--rm',
				'--name',
				`${manifest.project}-pki-regression`,
				...labelArgs(manifest.runId),
				'--network',
				'none',
				'--read-only',
				'--cap-drop',
				'ALL',
				'--mount',
				`type=volume,src=${volume},dst=/tls`,
				'--entrypoint',
				'openssl',
				'postgres:18.6-bookworm',
				'req',
				'-invalid-lab-regression-option',
			]),
		).rejects.toThrow('command_failed');

		await expect(access(join(manifest.directory, 'doctor.json'))).rejects.toThrow();

		const stopped = await cli(['down', '--run-id', manifest.runId]);

		expect(stopped.code).toBe(0);

		const cleaned = await cli(['cleanup', '--run-id', manifest.runId, '--apply', '--owned-only']);

		await mkdir(resultDirectory, { recursive: true });

		await writeFile(
			join(resultDirectory, 'fix-round1-partial-pki.json'),
			JSON.stringify({ runId: manifest.runId, missingDoctor: true, stopped, cleaned }, null, 2),
		);

		expect(cleaned.code).toBe(0);
		expect(JSON.parse(cleaned.out).cleaned).toBe(true);
		await expect(access(manifest.directory)).rejects.toThrow();
		expect(await docker(['volume', 'ls', '--filter', `name=^${volume}$`, '--format', '{{.Name}}'])).toBe('');
	} finally {
		if (
			await access(manifest.directory).then(
				() => true,
				() => false,
			)
		)
			await cleanup(manifest, true);
	}
}, 180000);

for (const mode of ['slow', 'fail'])
	test(`ошибка первого child (${mode}) не прерывает остальные stop, повторный shutdown завершается`, async () => {
		const group = [];
		const testStopBudgetMs = 1000;

		try {
			for (const [name, behavior] of [
				['hydra-0', mode],
				['hydra-1', 'ok'],
				['caddy', 'hold'],
				['toxiproxy', 'hold'],
			])
				group.push(await fixture(behavior, name));

			const result = await stopOwnedChildren(group, testStopBudgetMs);

			expect(result.complete).toBe(false);

			expect(
				result.failures.map((item) => item.name),
				JSON.stringify(result),
			).toEqual(['hydra-0']);

			expect(group[1].child.exitCode).toBe(0);

			for (const child of group.slice(2)) expect(child.child.exitCode !== null || child.child.signalCode !== null).toBe(true);
			if (mode === 'slow') {
				expect(result.alive).toEqual(['hydra-0']);

				const exited = once(group[0].child, 'exit');

				group[0].child.send('release-slow');
				await exited;
			} else expect(result.alive).toEqual([]);

			expect((await stopOwnedChildren(group, testStopBudgetMs)).complete).toBe(true);
		} finally {
			for (const { child } of group) await release(child);
		}
	}, 30000);
