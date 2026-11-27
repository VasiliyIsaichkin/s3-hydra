import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { registerLargeChild, sampleResources, parseCredits } from './large-resources';
import { photoHttp } from './photo-http';
import { assertResources, control } from './resources';
import { readManifest } from './system';

type Input = { runId: string; endpoint: string; bucket: string; key: string; access: string; secret: string; size: number; byte: number; concurrency: number };

async function run(input: Input) {
	if (!/^[0-9a-f-]{36}$/.test(input.runId) || !/^t09-photo-(65536|262144|1048576)$/.test(input.key) || ![65536, 262144, 1048576].includes(input.size))
		throw new Error('photo_input_scope');

	const manifest = await readManifest(input.runId);

	await assertResources(manifest);

	const endpoints = [`https://localhost:${manifest.ports.s3Lb}`, ...manifest.sources.map((s) => s.origin)];

	if (!endpoints.includes(input.endpoint)) throw new Error('photo_endpoint_scope');
	await registerLargeChild(input.runId, 'resources');

	const ca = await readFile(join(manifest.directory, 'private/ca.crt'));
	const client = photoHttp(ca, { ...input, url: new URL(`/${input.bucket}/${input.key}`, input.endpoint) }, input.concurrency);
	const finish = await sampleResources(manifest);
	const boundary = async () => {
		const [stats, ...metrics] = await Promise.all([
			control(manifest, 'stats', { route: 'A' }),
			...manifest.ports.hydra.map(async (p) => {
				const response = await fetch(`http://127.0.0.1:${p.operations}/metrics`, { signal: AbortSignal.timeout(5000), proxy: '' });

				if (!response.ok) throw new Error('photo_metrics_status');
				return parseCredits(await response.text());
			}),
		]);
		const pages = (stats as { controlledMetadataResponses?: number }).controlledMetadataResponses;

		if (!Number.isSafeInteger(pages)) throw new Error('photo_background_counter');
		return {
			at: new Date().toISOString(),
			pages,
			observerWaiters  : metrics.reduce((n, m) => n + m.s3_hydra_observer_foreground_waiters, 0),
			observerDeferred : metrics.reduce((n, m) => n + m.s3_hydra_observer_foreground_deferred_total, 0),
		};
	};

	try {
		await client.wave(5000);

		const before = await boundary();
		const measurements = await client.wave(30000);
		const after = await boundary();
		const resources = await finish();

		return {
			status   : measurements.errors === 0 && resources.complete ? 'PASS' : 'FAIL',
			protocol : { version: 2, warmupMs: 5000, measurementMs: 30000 },
			measurements,
			resources,
			backgroundWave: {
				before,
				after,
				pages    : after.pages! - before.pages!,
				deferred : after.observerDeferred - before.observerDeferred,
				yielded  : before.observerWaiters > 0 || after.observerWaiters > 0 || after.observerDeferred > before.observerDeferred,
			},
		};
	} finally {
		client.close();
		await finish();
	}
}

if (import.meta.main) {
	try {
		const text = await Bun.stdin.text();

		if (text.length > 65536) throw new Error('photo_input_limit');

		const result = await run(JSON.parse(text) as Input);

		console.log(JSON.stringify(result));
		process.exitCode = result.status === 'PASS' ? 0 : 1;
	} catch (error) {
		const reason =
			error instanceof Error && /^(photo|large|ownership|fixture)_[a-z0-9_]{1,80}$/i.test(error.message) ? error.message : 'photo_client_failed';

		console.log(JSON.stringify({ status: 'FAIL', reason }));
		process.exitCode = 1;
	}
}
