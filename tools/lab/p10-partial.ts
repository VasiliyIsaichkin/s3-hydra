import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { request } from 'node:http';

import { signHeaders } from '../../checks/s3s/sigv4';
import { registerLargeChild } from './large-resources';
import { readManifest } from './system';

type Input = { runId: string; owner: number; bucket: string; key: string; access: string; secret: string; upload?: string };

async function run(input: Input) {
	const m = await readManifest(input.runId);
	const port = m.ports.hydra[input.owner]?.s3;

	assert(port && /^s10-crash-[0-9a-f-]{36}$/.test(input.key), 'partial_scope');
	await registerLargeChild(m.runId, 'resources');

	const size = input.upload ? 8 : 9;
	const prefix = input.upload ? 4 : 8;
	const chunk = Buffer.alloc(1048576, 53);
	const hash = createHash('sha256');

	for (let i = 0; i < size; i++) hash.update(chunk);

	const url = new URL(`/${input.bucket}/${input.key}`, `http://127.0.0.1:${port}`);

	if (input.upload) {
		url.searchParams.set('uploadId', input.upload);
		url.searchParams.set('partNumber', '1');
	}

	const signed = signHeaders({
		method: 'PUT',
		url,
		accessKey   : input.access,
		secretKey   : input.secret,
		payloadHash : hash.digest('hex'),
		headers     : { 'content-length': String(size * 1048576) },
	});

	await new Promise<void>((resolve, reject) => {
		let ready = false;

		const call = request(url, { method: 'PUT', headers: signed.headers, timeout: 30000 }, (response) => {
			response.resume();
			response.on('end', () => reject(new Error(`partial_unexpected_response:${response.statusCode}`)));
		});

		call.on('error', () => (ready ? resolve() : reject(new Error('partial_transport_before_prefix'))));
		call.on('timeout', () => call.destroy(new Error('partial_timeout')));

		(async () => {
			for (let i = 0; i < prefix; i++) await new Promise<void>((written, failed) => call.write(chunk, (error) => (error ? failed(error) : written())));
			ready = true;

			console.log(JSON.stringify({ ready: true, sentBytes: prefix * 1048576, expectedBytes: size * 1048576 }));
			// Deliberately omit the final bytes and EOF until the owner is killed.
		})().catch(reject);
	});

	console.log(JSON.stringify({ pass: true, clientAck: false }));
}

if (import.meta.main) {
	try {
		const raw = await Bun.stdin.text();

		assert(raw.length < 16384, 'partial_input_limit');
		await run(JSON.parse(raw));
	} catch (error) {
		console.error(JSON.stringify({ error: 'partial_control_failed', reason: error instanceof Error ? error.message.split('\n')[0] : 'unknown' }));
		process.exitCode = 1;
	}
}
