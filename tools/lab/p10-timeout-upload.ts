import assert from 'node:assert/strict';
import { request } from 'node:http';

import { signHeaders } from '../../checks/s3s/sigv4';
import { repeatedHash } from './benchmark-http';
import { readManifest } from './system';

if (import.meta.main) {
	try {
		const raw = await Bun.stdin.text();

		assert(raw.length < 16384);

		const input = JSON.parse(raw) as { runId: string; bucket: string; key: string; access: string; secret: string };
		const m = await readManifest(input.runId);

		assert(input.key.startsWith('s10-write-timeout-'));

		const url = new URL(`/${input.bucket}/${input.key}`, `http://127.0.0.1:${m.ports.hydra[0].s3}`);
		const signed = signHeaders({
			method: 'PUT',
			url,
			accessKey   : input.access,
			secretKey   : input.secret,
			payloadHash : repeatedHash(65536, 37),
			headers     : { 'content-length': '65536' },
		});
		const start = performance.now();
		const reply = await new Promise<{ status: number; body: string }>((resolve, reject) => {
			const call = request(url, { method: 'PUT', headers: signed.headers, timeout: 15000 }, (response) => {
				let text = '';

				response.on('data', (b: Buffer) => {
					text += b.toString();

					if (text.length > 65536) call.destroy(new Error('timeout_response_limit'));
				});

				response.on('end', () => {
					call.destroy();
					resolve({ status: response.statusCode ?? 0, body: text });
				});

				response.on('error', reject);
			});

			call.on('error', reject);
			call.on('timeout', () => call.destroy(new Error('timeout_upload_deadline')));
			call.write(Buffer.alloc(1024, 37));
			// A verified prefix, without EOF. Hydra's existing idle timeout must fire.
		});

		assert.equal(/<Code>([^<]+)<\/Code>/.exec(reply.body)?.[1], 'RequestTimeout');
		assert(performance.now() - start >= 5000 && performance.now() - start < 12000);
		console.log(JSON.stringify({ pass: true, clientAck: false, status: reply.status, elapsedMs: performance.now() - start }));
	} catch {
		console.log(JSON.stringify({ pass: false, reason: 'write_timeout_control_failed' }));
		process.exitCode = 1;
	}
}
