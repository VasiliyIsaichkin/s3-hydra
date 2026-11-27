import assert from 'node:assert/strict';

import { PeerClient, geoSql, type Entity, type Pair } from './p11-client';
import { peerNative } from './p11-native';

export async function peerImport(c: PeerClient): Promise<string[]> {
	const name = 'p11-import-' + crypto.randomUUID().slice(0, 8),
		physical = [name + '-a', name + '-b'];
	const key = 'history.jpg',
		payload = 'two imported versions with identical bytes';

	for (const index of [0, 1]) {
		assert.equal((await peerNative(c, index, physical[index], '', 'PUT')).status, 200);

		assert.equal(
			(
				await peerNative(
					c,
					index,
					physical[index],
					'',
					'PUT',
					'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>',
					'?versioning',
				)
			).status,
			200,
		);
	}

	const nativeIds: string[] = [];

	for (let i = 0; i < 2; i++) {
		const r = await peerNative(c, 0, physical[0], key, 'PUT', payload);

		assert.equal(r.status, 200);

		const id = r.headers.get('x-amz-version-id');

		assert(id);
		nativeIds.push(id);
		await r.arrayBuffer();
	}

	assert.notEqual(nativeIds[0], nativeIds[1]);

	const bucket = await c.api(0, '/buckets', 'POST', {
		name,
		displayName : 'Imported history',
		policy      : { conflictMode: 'primary_site', versioningMode: 'enabled', importExistingVersions: true },
	});

	assert.equal(bucket.status, 201);

	const credentials = await c.api<{ items: Entity[] }>(0, '/credentials');

	assert.equal(credentials.status, 200);

	const credential = credentials.value.items[0].id;
	const sources: string[] = [];

	for (const index of [0, 1]) {
		const created = await c.api(0, '/sources', 'POST', {
			name            : physical[index],
			endpoint        : c.m.sources[index].origin,
			bucketName      : physical[index],
			region          : 'us-east-1',
			addressingStyle : 'path',
			credentialId    : credential,
			verifyTls       : true,
		});

		assert.equal(created.status, 202);
		await c.operation(created.value.id);

		const list = await c.api<{ items: (Entity & { name: string })[] }>(0, '/sources');
		const source = list.value.items.find((v) => v.name === physical[index]);

		assert(source);
		sources.push(source.id);

		const current = await c.api(0, `/buckets/${bucket.value.id}`),
			attach = await c.api(
				0,
				`/buckets/${bucket.value.id}/sources`,
				'POST',
				{ sourceId: source.id, readPriority: index, observeExternal: false },
				current.value.revision,
			);

		assert.equal(attach.status, 202);
		await c.operation(attach.value.id);
	}

	const grants = [{ bucketId: bucket.value.id, mode: 'simple', access: 'read_only' }];
	const principal = await c.api(0, '/principals', 'POST', { name, grants });

	assert.equal(principal.status, 201);

	const clientKey = await c.api<{ key: Entity; sensitive: Pair }>(0, '/keys', 'POST', { name, principalId: principal.value.id, grants });

	assert.equal(clientKey.status, 201);
	// P11 transfers the catalog and native mappings, not S3 object bodies. The
	// imported current/history copies are on A; standby reads those exact copies.
	await c.caughtUp();

	const listed = await c.s3(1, clientKey.value.sensitive, name, '', 'GET', undefined, '?versions');

	assert.equal(listed.status, 200);

	const xml = await listed.text(),
		versions = [...xml.matchAll(/<Version>([\s\S]*?)<\/Version>/g)].filter((v) => v[1].includes('<Key>history.jpg</Key>'));

	assert.equal(versions.length, 2, 'imported identical bytes are not deduplicated as versions');
	assert.equal(versions.filter((v) => v[1].includes('<IsLatest>true</IsLatest>')).length, 1);

	for (const v of versions) {
		const id = /<VersionId>([^<]+)<\/VersionId>/.exec(v[1])?.[1];

		assert(id);

		const r = await c.s3(1, clientKey.value.sensitive, name, key, 'GET', undefined, '?versionId=' + encodeURIComponent(id));

		assert.equal(r.status, 200);
		assert.equal(await r.text(), payload);
	}

	assert.equal(
		await geoSql(
			c.m,
			1,
			`SELECT count(*) FROM object_revision WHERE bucket_id='${bucket.value.id}' AND kind='put' AND origin_site IS NULL AND origin_source_id='${sources[0]}'`,
		),
		'2',
		'native history retains its real author',
	);

	return ['T11-CATALOG:import-latest'];
}
