import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { sha256 } from '../../checks/s3s/sigv4';
import { exactSignature } from './p10-signing';
import { protocolTransport } from './protocol-wire';
import { readManifest } from './system';

type Input = { runId: string; bucket: string; prefix: string; access: string; secret: string; rejected: string[] };

const suffixes = { unicode: 'я-фото', space: 'a b', percent: '%2F', plus: 'a+b', nested: 'dir/leaf', 'dot-segments': 'raw/../leaf', 'fake-marker': 'marker' };

async function run(input: Input) {
	assert(/^s10-key-[0-9a-f-]{36}$/.test(input.prefix), 'key_control_scope');

	const m = await readManifest(input.runId);
	const origin = `https://localhost:${m.ports.s3Lb}`;
	const send = protocolTransport(new URL(origin), await readFile(join(m.directory, 'private/ca.crt')));
	const data = Buffer.from('independent-exact-key-payload');
	const variants: unknown[] = [];
	const encode = (key: string) =>
		key
			.split('/')
			.map((part) => encodeURIComponent(part).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`))
			.join('/');

	for (const mode of ['sigv4', 'presigned'])
		for (const [name, suffix] of Object.entries(suffixes)) {
			const key = `${input.prefix}-${mode}-${suffix}`;
			const path = `/${input.bucket}/${encode(key)}`;
			const request = async (method: string, body?: Buffer) => {
				const signed = exactSignature({ origin, method, path, access: input.access, secret: input.secret, body, presigned: mode === 'presigned' });

				if (name === 'fake-marker') {
					signed.request.headers['x-hydra-lab-upstream'] = 'foreign';
					signed.request.headers['x-hydra-lab-front-request'] = 'foreign';
				}

				return send(method, signed.request, body, false, signed.target);
			};
			const put = await request('PUT', data);

			if (input.rejected.includes(name)) {
				const code = /<Code>([^<]+)<\/Code>/.exec(put.body.toString())?.[1];

				assert(put.status >= 400 && !['SignatureDoesNotMatch', 'AccessDenied'].includes(code ?? ''), 'exact_key_rejection_must_follow_valid_auth');
				variants.push({ id: `T10-LB-02:${mode}-${name}`, pass: true, key, state: 'native_unsupported', status: put.status });
				continue;
			}

			assert.equal(put.status, 200, `exact_key_put:${name}`);

			const get = await request('GET');

			assert.equal(get.status, 200, `exact_key_get:${name}`);
			assert.equal(sha256(get.body), sha256(data), 'exact_key_bytes');

			assert(
				m.ports.hydra.some((p) => get.headers['x-hydra-lab-upstream'] === `tcp/127.0.0.1:${p.s3}`),
				'exact_key_owned_route',
			);

			assert.equal((await request('DELETE')).status, 204, 'exact_key_cleanup');
			variants.push({ id: `T10-LB-02:${mode}-${name}`, pass: true, key, state: 'supported', sha256: sha256(get.body) });
		}

	return { pass: true, variants };
}

if (import.meta.main) {
	try {
		const input = await Bun.stdin.text();

		assert(input.length < 16384, 'key_input_limit');
		console.log(JSON.stringify(await run(JSON.parse(input))));
	} catch (error) {
		console.error(JSON.stringify({ error: 'p10_key_control_failed', reason: error instanceof Error ? error.message.split('\n')[0] : 'unknown' }));
		process.exitCode = 1;
	}
}
