import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { sha256, signHeaders } from '../../checks/s3s/sigv4';
import { registerLargeChild } from './large-resources';
import { protocolTransport } from './protocol-wire';
import { readManifest } from './system';

type Input = { runId: string; bucket: string; access: string; secret: string; objects: { key: string; bytes: string; metadata?: string }[] };

if (import.meta.main) {
	try {
		const text = await Bun.stdin.text();

		if (text.length > 1048576) throw new Error('m1_input_limit');

		const input = JSON.parse(text) as Input;
		const m = await readManifest(input.runId);

		assert(input.objects.length > 0 && input.objects.length <= 12 && input.objects.every((o) => !o.key.includes('..')));
		await registerLargeChild(m.runId, 'resources');

		const endpoint = new URL(`https://localhost:${m.ports.s3Lb}`);
		const send = protocolTransport(endpoint, await readFile(join(m.directory, 'private/ca.crt')));
		const rows = [];

		for (const object of input.objects) {
			const url = new URL(`/${input.bucket}/${object.key.split('/').map(encodeURIComponent).join('/')}`, endpoint);
			const response = await send('GET', signHeaders({ method: 'GET', url, accessKey: input.access, secretKey: input.secret }));

			assert.equal(response.status, 200);

			const expected = sha256(Buffer.from(object.bytes, 'base64'));

			assert.equal(sha256(response.body), expected);

			if (object.metadata) assert.equal(response.headers['x-amz-meta-user-field'], object.metadata);
			assert(m.ports.hydra.some((p) => response.headers['x-hydra-lab-upstream'] === `tcp/127.0.0.1:${p.s3}`));
			rows.push({ key: object.key, bytes: response.body.length, sha256: expected, upstream: response.headers['x-hydra-lab-upstream'] });
		}

		console.log(JSON.stringify({ status: 'PASS', rows }));
	} catch {
		console.log(JSON.stringify({ status: 'FAIL', reason: 'm1_independent_oracle' }));
		process.exitCode = 1;
	}
}
