import { createHash } from 'node:crypto';
import { Agent, request } from 'node:https';

import { signHeaders } from '../../checks/s3s/sigv4';
import { mixedKey } from './benchmark-mixed';
import { percentile } from './photo-http';
import type { BenchmarkWindow } from './p10-benchmark-plan';

export type TransferTarget = { url: URL; access: string; secret: string; size: number; byte: number };

export function repeatedHash(size: number, byte: number): string {
	if (!Number.isSafeInteger(size) || size < 0 || size > 1073741824 || !Number.isInteger(byte) || byte < 0 || byte > 255)
		throw new Error('benchmark_body_scope');

	const hash = createHash('sha256');
	const chunk = Buffer.alloc(65536, byte);

	for (let offset = 0; offset < size; offset += chunk.length) hash.update(chunk.subarray(0, Math.min(chunk.length, size - offset)));
	return hash.digest('hex');
}

export function benchmarkErrorCode(body: string): string {
	const code = /<Code>([A-Za-z0-9_]{1,64})<\/Code>/.exec(body)?.[1];
	const known = [
		'AccessDenied',
		'BadDigest',
		'InternalError',
		'InvalidRequest',
		'NoSuchKey',
		'NoSuchUpload',
		'NotImplemented',
		'OperationAborted',
		'PreconditionFailed',
		'RequestTimeout',
		'ServiceUnavailable',
		'SignatureDoesNotMatch',
		'SlowDown',
	];

	return code && known.includes(code) ? code : 'UnclassifiedS3Error';
}

/** The client generates/verifies a bounded stream independently of the Rust SDK. */
export function transferClient(ca: Buffer, concurrency: number) {
	const agent = new Agent({ keepAlive: true, maxSockets: concurrency, ca });
	const hashes = new Map<string, string>();

	return {
		close : () => agent.destroy(),
		one   : async (target: TransferTarget, method: 'GET' | 'PUT' | 'DELETE') => {
			if (target.url.protocol !== 'https:' || target.url.hostname !== 'localhost') throw new Error('benchmark_endpoint_scope');

			const cacheKey = `${target.size}:${target.byte}`;

			let expected = hashes.get(cacheKey);

			if (!expected) {
				expected = repeatedHash(target.size, target.byte);

				hashes.set(cacheKey, expected);
			}

			const started = performance.now();
			const signed = signHeaders({
				method,
				url         : target.url,
				accessKey   : target.access,
				secretKey   : target.secret,
				payloadHash : method === 'PUT' ? expected : 'UNSIGNED-PAYLOAD',
				headers     : method === 'PUT' ? { 'content-length': String(target.size) } : {},
			});

			return new Promise<{
				bytes              : number;
				ttfb               : number;
				latency            : number;
				status             : number;
				sha256?            : string;
				errorCode?         : string;
				retryAfterSeconds? : number;
			}>((resolve, reject) => {
				const call = request(target.url, { agent, ca, method, headers: signed.headers, timeout: 30000 }, (res) => {
					const hash = createHash('sha256');

					let bytes = 0,
						ttfb = 0,
						errorBody = '';

					res.on('data', (chunk: Buffer) => {
						if (!ttfb) ttfb = performance.now() - started;
						bytes += chunk.length;

						if ((res.statusCode ?? 0) >= 400 && errorBody.length < 4096) errorBody += chunk.subarray(0, 4096 - errorBody.length).toString('utf8');

						if (bytes > (method === 'GET' ? target.size : 65536)) call.destroy(new Error('benchmark_response_limit'));
						hash.update(chunk);
					});

					res.on('error', () => reject(new Error('benchmark_response_transport')));

					res.on('end', () => {
						const digest = hash.digest('hex'),
							status = res.statusCode ?? 0;
						const retry = res.headers['retry-after'];
						const retryAfterSeconds = typeof retry === 'string' && /^\d{1,5}$/.test(retry) && Number(retry) <= 86400 ? Number(retry) : undefined;

						if (method === 'GET' && status === 200 && (bytes !== target.size || digest !== expected))
							return reject(new Error('benchmark_byte_oracle'));

						resolve({
							bytes   : method === 'PUT' ? target.size : bytes,
							ttfb    : ttfb || performance.now() - started,
							latency : performance.now() - started,
							status,
							sha256    : method === 'GET' ? digest : undefined,
							errorCode : status >= 400 ? benchmarkErrorCode(errorBody) : undefined,
							retryAfterSeconds,
						});
					});
				});

				call.on('error', () => reject(new Error('benchmark_transport')));
				call.on('timeout', () => call.destroy(new Error('benchmark_transfer_timeout')));

				if (method !== 'PUT') {
					call.end();

					return;
				}

				void (async () => {
					const chunk = Buffer.alloc(65536, target.byte);

					for (let offset = 0; offset < target.size; offset += chunk.length)
						await new Promise<void>((written, failed) =>
							call.write(chunk.subarray(0, Math.min(chunk.length, target.size - offset)), (error) => (error ? failed(error) : written())),
						);

					call.end();
				})().catch(() => call.destroy(new Error('benchmark_upload_failed')));
			});
		},
	};
}

export async function mixedWave(
	client      : ReturnType<typeof transferClient>,
	target      : TransferTarget,
	durationMs  : number,
	concurrency : number,
	window      : BenchmarkWindow,
) {
	const started = performance.now(),
		deadline = started + durationMs;
	const ttfb: number[] = [],
		latency: number[] = [];
	const statuses: Record<string, number> = {},
		methods: Record<string, number> = {},
		errorCodes: Record<string, number> = {},
		errorsByMethod: Record<string, number> = {};
	const errorSamples: { method: string; status: number; code: string; worker: number; index: number; keySha256: string; retryAfterSeconds?: number }[] = [];
	const mutations: { key: string; method: 'PUT' | 'DELETE' }[] = [];

	let bytes = 0,
		errors = 0;

	await Promise.all(
		Array.from({ length: concurrency }, async (_, worker) => {
			let index = 0;

			while (performance.now() < deadline) {
				const position = index++ % 10,
					method = position < 7 ? 'GET' : position < 9 ? 'PUT' : 'DELETE';
				const url = new URL(target.url);

				const key =
					method === 'GET'
						? undefined
						: mixedKey(window, durationMs, worker, Math.floor((index - 1) / 10), method === 'DELETE' ? 'delete' : position === 8 ? 'b' : 'a');

				if (key) url.pathname = url.pathname.replace(/[^/]+$/, key);

				const result = await client.one({ ...target, url }, method);
				statuses[result.status] = (statuses[result.status] ?? 0) + 1;
				methods[method] = (methods[method] ?? 0) + 1;

				if (![200, 204].includes(result.status)) {
					errors++;

					const code = result.errorCode ?? 'UnclassifiedS3Error';
					errorCodes[code] = (errorCodes[code] ?? 0) + 1;
					errorsByMethod[method] = (errorsByMethod[method] ?? 0) + 1;

					if (errorSamples.length < 16)
						errorSamples.push({
							method,
							status: result.status,
							code,
							worker,
							index,
							keySha256         : createHash('sha256').update(url.pathname).digest('hex'),
							retryAfterSeconds : result.retryAfterSeconds,
						});
				} else {
					if (key && method !== 'GET') mutations.push({ key, method });
					ttfb.push(result.ttfb);
					latency.push(result.latency);
					bytes += result.bytes;
				}

				if (ttfb.length > 1000000) throw new Error('benchmark_samples_limit');
			}
		}),
	);

	const seconds = (performance.now() - started) / 1000;

	return {
		seconds,
		requests: ttfb.length,
		errors,
		statuses,
		methods,
		errorCodes,
		errorsByMethod,
		errorSamples,
		mutations,
		bytes,
		requestsPerSecond : ttfb.length / seconds,
		bytesPerSecond    : bytes / seconds,
		ttfbMs            : { p50: percentile(ttfb, 0.5), p95: percentile(ttfb, 0.95), p99: percentile(ttfb, 0.99) },
		latencyMs         : { p50: percentile(latency, 0.5), p95: percentile(latency, 0.95), p99: percentile(latency, 0.99) },
	};
}
