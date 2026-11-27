import { createHash } from 'node:crypto';
import { request, Agent } from 'node:https';

import { signHeaders } from '../../checks/s3s/sigv4';

export type PhotoTarget = { url: URL; access: string; secret: string; size: number; byte: number };

export function percentile(values: number[], p: number): number {
	if (!values.length || p <= 0 || p > 1) throw new Error('photo_percentile');
	values.sort((a, b) => a - b);

	return values[Math.ceil(p * values.length) - 1];
}

/** Bounded keep-alive client with an independent signer and complete-byte oracle. */
export function photoHttp(ca: Buffer, target: PhotoTarget, concurrency: number) {
	if (target.url.protocol !== 'https:' || !['localhost', '127.0.0.1'].includes(target.url.hostname) || ![1, 8, 32, 128].includes(concurrency))
		throw new Error('photo_http_scope');

	const agent = new Agent({ keepAlive: true, maxSockets: concurrency, ca });
	const expected = createHash('sha256').update(Buffer.alloc(target.size, target.byte)).digest('hex');
	const one = () =>
		new Promise<{ ttfb: number; latency: number; bytes: number; status: number; code?: string }>((resolve, reject) => {
			const signed = signHeaders({ method: 'GET', url: target.url, accessKey: target.access, secretKey: target.secret, payloadHash: 'UNSIGNED-PAYLOAD' });
			const start = performance.now();
			const req = request(target.url, { agent, ca, timeout: 15000, headers: signed.headers }, (res) => {
				let ttfb = 0,
					bytes = 0;
				let errorBody = '';

				const hash = createHash('sha256');

				res.on('data', (chunk: Buffer) => {
					if (!ttfb) ttfb = performance.now() - start;
					bytes += chunk.length;

					if (bytes > Math.max(target.size, 65536)) req.destroy(new Error('photo_response_limit'));
					hash.update(chunk);

					if (res.statusCode !== 200 && errorBody.length < 65536) errorBody += chunk.toString('utf8');
				});

				res.on('end', () => {
					const status = res.statusCode ?? 0;

					if (status === 200 && (bytes !== target.size || hash.digest('hex') !== expected)) reject(new Error('photo_byte_oracle'));
					else
						resolve({
							ttfb    : ttfb || performance.now() - start,
							latency : performance.now() - start,
							bytes,
							status,
							code: /<Code>([A-Za-z0-9_]+)<\/Code>/.exec(errorBody)?.[1],
						});
				});

				res.on('error', () => reject(new Error('photo_response_transport')));
			});

			req.on('timeout', () => req.destroy(new Error('photo_timeout')));
			req.on('error', () => reject(new Error('photo_transport')));
			req.end();
		});

	return {
		close : () => agent.destroy(),
		wave  : async (durationMs: number) => {
			const started = performance.now(),
				deadline = started + durationMs;
			const ttfb: number[] = [];
			const latency: number[] = [];
			const statuses: Record<string, number> = {};
			const errorCodes: Record<string, number> = {};

			let bytes = 0,
				errors = 0;

			await Promise.all(
				Array.from({ length: concurrency }, async () => {
					while (performance.now() < deadline) {
						const r = await one();
						statuses[r.status] = (statuses[r.status] ?? 0) + 1;

						if (r.status !== 200) {
							errors++;

							const code = r.code ?? 'UnparsedError';
							errorCodes[code] = (errorCodes[code] ?? 0) + 1;
						} else {
							ttfb.push(r.ttfb);
							latency.push(r.latency);
							bytes += r.bytes;
						}

						if (ttfb.length > 1000000) throw new Error('photo_samples_limit');
					}
				}),
			);

			const seconds = (performance.now() - started) / 1000;

			return {
				seconds,
				requests: ttfb.length,
				errors,
				statuses,
				errorCodes,
				bytes,
				requestsPerSecond : ttfb.length / seconds,
				bytesPerSecond    : bytes / seconds,
				ttfbMs            : { p50: percentile(ttfb, 0.5), p95: percentile(ttfb, 0.95), p99: percentile(ttfb, 0.99) },
				latencyMs         : { p50: percentile(latency, 0.5), p95: percentile(latency, 0.95), p99: percentile(latency, 0.99) },
				expectedSha256    : expected,
			};
		},
	};
}
