import assert from 'node:assert/strict';

import { sha256 } from '../../checks/s3s/sigv4';
import { openStream } from './p10-stream-http';
import { readManifest } from './system';

type Input = {
	runId  : string;
	bucket : string;
	key    : string;
	access : string;
	secret : string;
	token  : string;
	owner  : number;
	h2     : boolean;
	mode   : 'graceful' | 'deadline' | 'cancel';
	range  : boolean;
	ids    : string[];
};

async function run(input: Input) {
	const m = await readManifest(input.runId);

	assert(/^s10-stream-[0-9a-f-]{36}$/.test(input.key), 'drain_key_scope');

	const ports = m.ports.hydra[input.owner];

	assert(ports, 'drain_owner');

	const control = async (action: string, body: unknown) => {
		const r = await fetch(`http://127.0.0.1:${m.ports.control}/${action}`, {
			method  : 'POST',
			headers : { authorization: `Bearer ${input.token}`, 'content-type': 'application/json' },
			body    : JSON.stringify(body),
			signal  : AbortSignal.timeout(15000),
		});

		assert.equal(r.status, 200, `drain_control:${action}`);

		return r.json();
	};
	const barrier = crypto.randomUUID();

	await control('fault', { route: 'A', fault: { kind: 'response-body-barrier', method: 'GET', path: `/local-a/${input.key}`, afterBytes: 65536, barrier } });
	await control('fault', { route: 'B', fault: { kind: 'delay', delayMs: 0, method: 'GET', path: `/local-b/${input.key}` } });

	const stream = openStream({
		origin : `http://127.0.0.1:${ports.s3}`,
		path   : `/${input.bucket}/${input.key}`,
		access : input.access,
		secret : input.secret,
		h2     : input.h2,
		range  : input.range ? 'bytes=65536-2097151' : undefined,
	});

	try {
		await Promise.all([stream.first, control('barrier/wait', { route: 'A', barrier })]);

		let elapsed: number | undefined;

		if (input.mode === 'cancel') {
			stream.cancel();
			await control('barrier/release', { route: 'A', barrier });
			await stream.done.catch(() => {});
		} else {
			const stopping = control('stop', { index: input.owner });
			const readyDeadline = performance.now() + 4000;

			for (;;) {
				const r = await fetch(`http://127.0.0.1:${ports.operations}/readyz`, { signal: AbortSignal.timeout(1000) });
				const value = (await r.json()) as { lifecycle?: string };

				if (r.status === 503 && value.lifecycle === 'draining') break;
				assert(performance.now() < readyDeadline, 'drain_state_deadline');
				await Bun.sleep(10);
			}

			const start = performance.now();
			const live = await fetch(`http://127.0.0.1:${ports.operations}/livez`);

			assert.equal(live.status, 200, 'drain_live');
			await live.body?.cancel();
			await stream.probe();

			if (input.mode === 'graceful') {
				await control('barrier/release', { route: 'A', barrier });

				const reply = await stream.done;

				assert.equal(reply.status, input.range ? 206 : 200, 'drain_response_status');
				assert.equal(reply.body.length, input.range ? 2031616 : 2097152, 'drain_exact_length');
				assert.equal(sha256(reply.body), sha256(Buffer.alloc(reply.body.length, 39)), 'drain_exact_bytes');
				await stopping;
			} else {
				await stopping;
				elapsed = performance.now() - start;

				const result = await stream.done.then(
					(r) => ({ bytes: r.body.length }),
					() => ({ bytes: -1 }),
				);

				assert(result.bytes < 2097152, 'drain_detectable_truncation');
				assert(elapsed < 3000, 'drain_global_deadline');
				await control('barrier/release', { route: 'A', barrier });
			}

			await control('restart', { index: input.owner });
		}

		const stats = (await control('stats', { route: 'B' })) as { watchedPaths: Record<string, Record<string, number>> };

		assert.equal(stats.watchedPaths[`/local-b/${input.key}`]?.GET ?? 0, 0, 'drain_no_parallel_or_stale_read');

		const end = performance.now() + 5000;

		for (;;) {
			const r = await fetch(`http://127.0.0.1:${ports.operations}/metrics`, { signal: AbortSignal.timeout(1000) });
			const values = Object.fromEntries(
				(await r.text())
					.trim()
					.split('\n')
					.map((l) => l.split(' ')),
			);

			if (Number(values.s3_hydra_body_credit_in_use_bytes) === 0 && Number(values.s3_hydra_foreground_inflight_requests) === 0) break;
			assert(performance.now() < end, 'drain_released_credits');
			await Bun.sleep(10);
		}

		return {
			pass     : true,
			variants : input.ids.map((id) => ({ id, pass: true, owner: input.owner, h2: input.h2, mode: input.mode, range: input.range, elapsedMs: elapsed })),
		};
	} finally {
		stream.close();
		await control('fault/clear', { route: 'A' });
		await control('fault/clear', { route: 'B' });
	}
}

if (import.meta.main) {
	try {
		const input = await Bun.stdin.text();

		assert(input.length < 16384, 'drain_input_limit');
		console.log(JSON.stringify(await run(JSON.parse(input))));
	} catch (error) {
		console.error(JSON.stringify({ error: 'p10_drain_control_failed', reason: error instanceof Error ? error.message.split('\n')[0] : 'unknown' }));
		process.exitCode = 1;
	}
}
