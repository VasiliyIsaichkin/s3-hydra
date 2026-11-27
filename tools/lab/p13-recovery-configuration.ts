import assert from 'node:assert/strict';
import { join } from 'node:path';

import { signHeaders } from '../../checks/s3s/sigv4';
import { secrets } from './fixtures';
import { PeerClient, type Entity, type Pair } from './p11-client';
import { control } from './resources';
import type { Manifest } from './model';

export async function native(m: Manifest, source: 0 | 1, key: string, method = 'GET', query = '') {
	const s = await secrets(m),
		url = new URL('/' + m.sources[source]!.bucket + '/' + key, m.sources[source]!.origin);

	url.search = query;

	const signed = signHeaders({ url, method, accessKey: s.s3Access!, secretKey: s.s3Secret! });

	return fetch(signed.url, {
		method,
		headers : signed.headers,
		tls     : { ca: await Bun.file(join(m.directory, 'private/ca.crt')).text() },
		signal  : AbortSignal.timeout(15000),
	});
}

export async function configure(client: PeerClient) {
	const s = await secrets(client.m),
		name = 'p13-reconstructed';
	const bucket = await client.api(0, '/buckets', 'POST', {
		name,
		displayName : 'Recovered native data',
		policy      : { conflictMode: 'time_order', versioningMode: 'disabled' },
	});

	assert.equal(bucket.status, 201);

	const credential = await client.api(0, '/credentials', 'POST', {
		name              : 'fresh recovery credentials',
		keyPair           : { accessKeyId: s.s3Access, secretAccessKey: s.s3Secret },
		clientPrincipalId : null,
	});

	assert.equal(credential.status, 201);

	const sources: string[] = [];

	for (const source of client.m.sources) {
		const r = await client.api(0, '/sources', 'POST', {
			name            : source.route,
			endpoint        : source.origin,
			bucketName      : source.bucket,
			region          : 'us-east-1',
			addressingStyle : 'path',
			credentialId    : credential.value.id,
			verifyTls       : true,
		});

		assert.equal(r.status, 202);

		const list = await client.api<{ items: (Entity & { name: string })[] }>(0, '/sources');
		const id = list.value.items.find((v) => v.name === source.route)!.id;

		sources.push(id);

		const current = await client.api(0, `/buckets/${bucket.value.id}`);
		const attach = await client.api(
			0,
			`/buckets/${bucket.value.id}/sources`,
			'POST',
			{ sourceId: id, readPriority: sources.length - 1, observeExternal: false, scanInterval: '24h' },
			current.value.revision,
		);

		assert.equal(attach.status, 202);
	}

	const grants = [{ bucketId: bucket.value.id, mode: 'simple', access: 'read_write' }];
	const principal = await client.api(0, '/principals', 'POST', { name: 'fresh recovery principal', grants });

	assert.equal(principal.status, 201);

	const key = await client.api<{ key: Entity; sensitive: Pair }>(0, '/keys', 'POST', { name: 'fresh recovery key', principalId: principal.value.id, grants });

	assert.equal(key.status, 201);

	const fixture = { bucket: bucket.value.id, name, sources, pair: key.value.sensitive };

	await Bun.write(join(client.m.directory, 'private/p13-client.json'), JSON.stringify(fixture));

	return fixture;
}

export async function changingCalls(m: Manifest) {
	return Promise.all(
		['A', 'B'].map(async (route) => {
			const s = (await control(m, 'stats', { route })) as { methods: Record<string, number> };

			return Object.fromEntries(['PUT', 'POST', 'DELETE', 'PATCH', 'OTHER'].map((k) => [k, s.methods[k]!]));
		}),
	);
}
