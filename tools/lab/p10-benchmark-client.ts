import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { mixedWave, transferClient } from './benchmark-http';
import { benchmarkState } from './benchmark-state';
import { registerLargeChild, sampleResources } from './large-resources';
import { isBenchmarkWindow, type BenchmarkWindow } from './p10-benchmark-plan';
import { resourceEvidence } from './p10-resource-evidence';
import { photoHttp } from './photo-http';
import { readManifest } from './system';

type Input = {
	runId     : string;
	window?   : BenchmarkWindow;
	endpoint  : string;
	bucket    : string;
	key       : string;
	access    : string;
	secret    : string;
	transfer? : { method: 'PUT' | 'GET'; size: number };
};

async function run(input: Input) {
	const m = await readManifest(input.runId);

	assert(m.profile === 'site' && m.sourceFixture === 'minio', 'benchmark_owned_site');
	assert([`https://localhost:${m.ports.s3Lb}`, ...m.sources.map((s) => s.origin)].includes(input.endpoint), 'benchmark_owned_endpoint');
	assert(/^s10-bench-[a-z0-9-]+$/.test(input.key), 'benchmark_owned_key');

	const ca = await readFile(join(m.directory, 'private/ca.crt'));
	const configuration = {
		runtime   : m.runtimeProfile,
		instances : m.ports.hydra.length,
		files     : await Promise.all(
			m.ports.hydra.map(async (_, index) => ({
				index,
				sha256: createHash('sha256')
					.update(await readFile(join(m.directory, `hydra-${index}.json`)))
					.digest('hex'),
			})),
		),
	};
	const url = new URL(`/${input.bucket}/${input.key}`, input.endpoint);

	await registerLargeChild(m.runId, 'resources');

	const finish = await sampleResources(m);
	const stream = transferClient(ca, input.window?.concurrency ?? 1);

	try {
		if (input.transfer) {
			assert([67108864, 1073741824].includes(input.transfer.size) && ['PUT', 'GET'].includes(input.transfer.method), 'benchmark_transfer_scope');

			const before = await benchmarkState(m);
			const result = await stream.one({ ...input, url, size: input.transfer.size, byte: 37 }, input.transfer.method);
			const after = await benchmarkState(m),
				resources = await finish();

			const memory = resourceEvidence(resources);

			return {
				pass: resources.complete && memory.pass && result.status === 200,
				before,
				after,
				resources,
				result,
				configuration,
				memory,
				p99: 'insufficient samples; individual transfer measurement',
			};
		}

		const w = input.window!;

		assert(isBenchmarkWindow(w), 'benchmark_window_protocol');

		const target = { ...input, url, size: w.size, byte: 37 };
		const photos = photoHttp(ca, target, w.concurrency);

		try {
			const wave = (duration: number) => (w.family === 'T10-BENCH-04' ? mixedWave(stream, target, duration, w.concurrency, w) : photos.wave(duration));

			const warmup = await wave(w.warmupMs);

			const before = await benchmarkState(m);

			if (w.mode === 'active-repair') {
				const response = await fetch(`http://127.0.0.1:${m.ports.toxiproxy}/proxies/edge-B`, {
					method  : 'POST',
					headers : { 'content-type': 'application/json' },
					body    : JSON.stringify({ enabled: true }),
					signal  : AbortSignal.timeout(5000),
					proxy   : '',
				});

				assert(response.ok, 'benchmark_repair_route');
				await response.body?.cancel();
			}

			const result = await wave(w.measurementMs),
				after = await benchmarkState(m),
				resources = await finish();

			return {
				pass   : resources.complete && warmup.errors === 0 && result.errors === 0 && result.requests > 0 && result.seconds >= 60,
				window : w,
				before,
				after,
				resources,
				result,
				warmup,
				configuration,
			};
		} finally {
			photos.close();
		}
	} catch (error) {
		const reason = error instanceof Error && /^benchmark_[a-z0-9_]+$/.test(error.message) ? error.message : 'benchmark_client_failed';
		const resources = await finish().catch(() => ({ complete: false, errors: ['resource_evidence_failed'] }));
		const after = await benchmarkState(m).catch(() => null);

		return { pass: false, reason, resources, after, configuration };
	} finally {
		stream.close();
		await finish();
	}
}

if (import.meta.main) {
	try {
		const raw = await Bun.stdin.text();

		assert(raw.length < 65536, 'benchmark_input_limit');

		const result = await run(JSON.parse(raw));

		console.log(JSON.stringify(result));
		process.exitCode = result.pass ? 0 : 1;
	} catch (error) {
		const reason = error instanceof Error && /^benchmark_[a-z0-9_]+$/.test(error.message) ? error.message : 'benchmark_client_failed';

		console.log(JSON.stringify({ pass: false, reason }));
		process.exitCode = 1;
	}
}
