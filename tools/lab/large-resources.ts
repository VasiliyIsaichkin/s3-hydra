import { mkdir, writeFile, readdir } from 'node:fs/promises';
import { join, resolve } from 'node:path';

import { root, hydraConfig, type Manifest, type Identity } from './model';
import { assertProcessIdentity, isReusedPid } from './ownership';
import { command, docker, identity } from './system';

export function parseCredits(text: string, expectedLimit = 67108864) {
	const values = Object.fromEntries(
		text
			.trim()
			.split('\n')
			.map((line) => line.split(' '))
			.map(([name, value]) => [name, Number(value)]),
	);
	const limit = values.s3_hydra_body_credit_limit_bytes;
	const used = values.s3_hydra_body_credit_in_use_bytes;
	const peak = values.s3_hydra_body_credit_observed_high_water_bytes;

	if (
		!Number.isSafeInteger(expectedLimit) ||
		expectedLimit < 1 ||
		limit !== expectedLimit ||
		!Number.isSafeInteger(used) ||
		!Number.isSafeInteger(peak) ||
		used < 0 ||
		peak < used ||
		peak > limit
	)
		throw new Error('large_credit_evidence_invalid');

	return values;
}

export async function registerLargeChild(runId: string, phase: string) {
	if (!/^[0-9a-f-]{36}$/.test(runId) || !['upload', 'verify', 'resources'].includes(phase)) throw new Error('large_child_scope');

	const record = await identity(process.pid);

	if (!record || resolve(record.executable).toLowerCase() !== resolve(process.execPath).toLowerCase()) throw new Error('large_child_identity');

	const directory = join(root, '.local/results', runId);

	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, `p08-large-child-${crypto.randomUUID()}.json`), JSON.stringify({ runId, phase, ...record }));
}

export async function stopLargeChildren(manifest: Manifest) {
	const directory = join(root, '.local/results', manifest.runId);
	const records = await readdir(directory).catch(() => []);
	const stopped: number[] = [];
	const retired: { pid: number; recordedStart: string; observedStart: string }[] = [];

	for (const name of records.filter((n) => /^p08-large-child-[0-9a-f-]{36}\.json$/.test(n))) {
		const record = JSON.parse(await Bun.file(join(directory, name)).text()) as Identity & { runId: string; phase: string };

		if (
			!Number.isSafeInteger(record.pid) ||
			record.pid < 1 ||
			!Number.isFinite(Date.parse(record.startedAt)) ||
			record.runId !== manifest.runId ||
			!['upload', 'verify', 'resources'].includes(record.phase) ||
			resolve(record.executable).toLowerCase() !== resolve(process.execPath).toLowerCase()
		)
			throw new Error('large_child_ownership');

		const actual = await identity(record.pid);

		if (!actual) continue;
		if (isReusedPid(record, actual)) {
			retired.push({ pid: record.pid, recordedStart: record.startedAt, observedStart: actual.startedAt });
			continue;
		}

		assertProcessIdentity(record, actual);
		process.kill(record.pid);

		for (let tries = 0; await identity(record.pid); tries++) {
			if (tries >= 20) throw new Error('large_child_still_alive');
			await Bun.sleep(100);
		}

		stopped.push(record.pid);
	}

	const result = { stopped, retired, active: 0 };

	if (records.length) await writeFile(join(directory, `large-children-stop-${crypto.randomUUID()}.json`), JSON.stringify(result, null, 2));
	return result;
}

export async function sampleResources(manifest: Manifest) {
	const records = manifest.processes.filter((p) => p.name.startsWith('hydra-'));
	const samples: { at: string; processes: unknown; containers: unknown; credits: unknown }[] = [];
	const errors: string[] = [];

	let pending: Promise<void> | undefined;

	const sample = async () => {
		for (const record of records) {
			const actual = await identity(record.pid);

			if (!actual) throw new Error('large_process_missing');
			assertProcessIdentity(record, actual);
		}

		const pids = records.map((p) => p.pid).join(',');
		const processes = JSON.parse(
			await command([
				'powershell.exe',
				'-NoLogo',
				'-NoProfile',
				'-NonInteractive',
				'-Command',
				`Get-Process -Id ${pids} | Select-Object Id,WorkingSet64,PeakWorkingSet64,CPU,@{Name='ProcessorAffinity';Expression={$_.ProcessorAffinity.ToInt64().ToString()}} | ConvertTo-Json -Compress`,
			]),
		);
		const containers = (await docker(['stats', '--no-stream', '--format', '{{json .}}', ...manifest.containers.map((c) => c.name)]))
			.split(/\r?\n/)
			.filter(Boolean)
			.map((line) => JSON.parse(line) as unknown);
		const credits = await Promise.all(
			manifest.ports.hydra.map(async (p, index) => {
				const response = await fetch(`http://127.0.0.1:${p.operations}/metrics`, { signal: AbortSignal.timeout(5000), proxy: '' });

				if (!response.ok) throw new Error('large_metrics_status');
				return parseCredits(await response.text(), hydraConfig(manifest, index).limits.bodyMemoryBytes);
			}),
		);

		samples.push({ at: new Date().toISOString(), processes, containers, credits });
	};

	await sample();

	const timer = setInterval(() => {
		if (pending) return;

		pending = sample()
			.catch(() => {
				errors.push('resource_sample_failed');
			})
			.finally(() => {
				pending = undefined;
			});
	}, 5000);

	let finished: Promise<{ processRecords: typeof records; samples: typeof samples; errors: string[]; complete: boolean }> | undefined;

	return () =>
		(finished ??= (async () => {
			clearInterval(timer);
			await pending;
			await sample();

			return { processRecords: records, samples, errors, complete: errors.length === 0 && samples.length >= 2 };
		})());
}
