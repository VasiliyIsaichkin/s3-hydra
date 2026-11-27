import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { databaseEnvironment } from './database';
import { secrets } from './fixtures';
import { root, dockerContext, type Manifest } from './model';
import { readManifest } from './system';

export async function stateChecks(manifest: Manifest) {
	const value = await secrets(manifest);
	const control = async (action: 'stop' | 'restart', index: number) => {
		const response = await fetch(`http://127.0.0.1:${manifest.ports.control}/${action}`, {
			method  : 'POST',
			headers : { authorization: `Bearer ${value.controlToken}`, 'content-type': 'application/json' },
			body    : JSON.stringify({ index }),
			signal  : AbortSignal.timeout(15000),
		});

		if (!response.ok) throw new Error(`${action}_hydra_failed`);
	};

	for (let index = 0; index < manifest.ports.hydra.length; index++) await control('stop', index);
	try {
		const child = Bun.spawn(['cargo', 'test', '--locked', '--test', 's02_state', '--', '--nocapture', '--test-threads=1'], {
			cwd : root,
			env : {
				...process.env,
				HYDRA_STATE_TEST_CONFIG : join(manifest.directory, 'hydra-0.json'),
				HYDRA_STATE_TOXIPROXY   : `http://127.0.0.1:${manifest.ports.toxiproxy}`,
				...(await databaseEnvironment(manifest)),
			},
			stdout      : 'pipe',
			stderr      : 'pipe',
			windowsHide : true,
			timeout     : 180000,
		});
		const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
		const publicFiles = [
			'manifest.json',
			'compose.json',
			'hydra-0.json',
			'migration.json',
			'coordinator.log',
			'caddy.log',
			...manifest.ports.hydra.map((_, index) => `hydra-${index}.log`),
		];
		const snapshots = (await Promise.all(publicFiles.map((file) => readFile(join(manifest.directory, file), 'utf8')))).join('\n');
		// Inspect owned server logs only in memory; never print/store raw PG logs.
		const logger = Bun.spawn(['docker', '--context', dockerContext, 'logs', `${manifest.project}-pg`], {
			stdout      : 'pipe',
			stderr      : 'pipe',
			windowsHide : true,
			timeout     : 10000,
		});
		const [pgOut, pgError, logCode] = await Promise.all([new Response(logger.stdout).text(), new Response(logger.stderr).text(), logger.exited]);

		if (logCode !== 0) throw new Error('pg_log_scan_failed');

		const canaries = [value.pgPassword, value.migrationPassword, value.runtimePassword, value.controlToken, ...Object.values(value.keyring.keys)];

		if (canaries.some((secret) => secret && (out + err + snapshots + pgOut + pgError).includes(secret))) throw new Error('secret_leak_detected');

		const directory = join(root, '.local/results', manifest.runId);

		await mkdir(directory, { recursive: true });

		const raw = `s02-${Date.now()}.txt`;

		await writeFile(join(directory, raw), `${out}\n${err}\nexit=${code}\n`);

		const report = {
			stage     : 'P02',
			runId     : manifest.runId,
			seed      : manifest.seed,
			checkedAt : new Date().toISOString(),
			status    : code === 0 ? 'PASS' : 'FAIL',
			exitCode  : code,
			raw,
			secretCanariesAbsent       : true,
			pgServerLogsCanariesAbsent : true,
			command                    : 'cargo test --locked --test s02_state -- --nocapture --test-threads=1',
		};

		await writeFile(join(directory, 'P02.json'), JSON.stringify(report, null, 2) + '\n');

		if (code !== 0) throw new Error(`s02_failed: ${raw}`);
		return report;
	} finally {
		for (let index = 0; index < manifest.ports.hydra.length; index++) await control('restart', index);
	}
}

if (import.meta.main) {
	try {
		console.log(JSON.stringify(await stateChecks(await readManifest()), null, 2));
	} catch (error) {
		console.error(error instanceof Error ? error.message : 'state_test_failed');
		process.exitCode = 1;
	}
}
