import assert from 'node:assert/strict';

import { PeerClient, type GeoFixture, type Pair, type Entity } from './p11-client';
import { waitFor } from './system';

export async function peerCatalog(client: PeerClient, f: GeoFixture): Promise<string[]> {
	const pendingName = 'p11-pending-' + crypto.randomUUID().slice(0, 8);
	const empty = await client.api(0, '/buckets', 'POST', {
		name        : pendingName,
		displayName : 'Pending catalogue',
		policy      : { conflictMode: 'primary_site', versioningMode: 'disabled' },
	});

	assert.equal(empty.status, 201);

	const grants = [{ bucketId: empty.value.id, mode: 'simple', access: 'read_only' }];
	const principal = await client.api(0, '/principals', 'POST', { name: 'Pending reader', grants });

	assert.equal(principal.status, 201);

	const key = await client.api<{ key: Entity; sensitive: Pair }>(0, '/keys', 'POST', { name: 'Pending reader', principalId: principal.value.id, grants });

	assert.equal(key.status, 201);
	await client.caughtUp();
	assert.equal((await client.s3(1, key.value.sensitive, pendingName, 'not-imported')).status, 503, 'no final 404 before CatalogReady');

	const path = `/buckets/${f.bucket}/policy`;

	const old = await client.api(0, path);

	assert.equal((await client.api(0, path, 'PATCH', { versioningMode: 'enabled' }, old.value.revision)).status, 202, 'explicit native versioning');

	await waitFor(
		async () => {
			const p = await client.api<Entity & { applyState: string }>(0, path);

			assert.notEqual(p.value.applyState, 'blocked', 'versioning apply');

			return p.value.applyState === 'applied';
		},
		'versioning native readback',
		120000,
	);

	await client.caughtUp();

	const remote = await client.api<Entity & { applyState: string }>(1, path);

	assert.equal(remote.value.applyState, 'applied', 'native policy readback replicated');

	const name = 'p11-version-history-' + crypto.randomUUID() + '.jpg',
		versions: string[] = [];

	for (let i = 0; i < 2; i++) {
		const r = await client.s3(0, f.pair, f.name, name, 'PUT', 'identical history payload', '', {
			'content-type'       : 'image/jpeg',
			'x-amz-meta-history' : 'kept',
		});

		assert.equal(r.status, 200, 'versioned PUT');

		const id = r.headers.get('x-amz-version-id');

		assert(id && id !== 'null');
		versions.push(id);
		await r.arrayBuffer();
		await client.replicated(f.bucket, name);
	}

	assert.notEqual(versions[0], versions[1], 'identical bytes retain distinct versions');

	for (const id of versions) {
		const r = await client.s3(1, f.pair, f.name, name, 'GET', undefined, '?versionId=' + encodeURIComponent(id));

		assert.equal(r.status, 200);
		assert.equal(await r.text(), 'identical history payload');
		assert.equal(r.headers.get('x-amz-meta-history'), 'kept');
	}

	let list = await client.s3(1, f.pair, f.name, '', 'GET', undefined, '?versions&prefix=' + encodeURIComponent(name));

	assert.equal(list.status, 200);

	let xml = await list.text();

	for (const id of versions) assert(xml.includes(id), 'version listing retains logical ID');

	const latest = [...xml.matchAll(/<Version>([\s\S]*?)<\/Version>/g)].filter((record) => record[1].includes('<IsLatest>true</IsLatest>'));

	assert.equal(latest.length, 1, 'exactly one current version');
	assert(latest[0][1].includes(`<VersionId>${versions[1]}</VersionId>`), 'the second successful PUT is current');

	const del = await client.s3(0, f.pair, f.name, name, 'DELETE');

	assert.equal(del.status, 204);

	const marker = del.headers.get('x-amz-version-id');

	assert(marker && marker !== 'null');
	await client.caughtUp();

	const absent = await client.s3(1, f.pair, f.name, name);

	assert.equal(absent.status, 404, 'replicated tombstone');
	assert.equal(absent.headers.get('x-amz-delete-marker'), 'true');

	const prior = await client.s3(1, f.pair, f.name, name, 'GET', undefined, '?versionId=' + encodeURIComponent(versions[0]));

	assert.equal(prior.status, 200);
	assert.equal(await prior.text(), 'identical history payload');
	assert.equal((await client.s3(0, f.pair, f.name, name, 'DELETE', undefined, '?versionId=' + encodeURIComponent(versions[0]))).status, 204);
	await client.caughtUp();

	assert.equal(
		(await client.s3(1, f.pair, f.name, name, 'GET', undefined, '?versionId=' + encodeURIComponent(versions[0]))).status,
		404,
		'specific version removal replicated',
	);

	list = await client.s3(1, f.pair, f.name, '', 'GET', undefined, '?versions&prefix=' + encodeURIComponent(name));
	xml = await list.text();

	assert(!xml.includes(versions[0]));
	assert(xml.includes(marker));

	return [
		'T11-READY:temporary-absence',
		'T11-CATALOG:versions',
		'T11-CATALOG:delete-marker',
		'T11-CATALOG:delete-version',
		'T11-CATALOG:native-policy-readback',
	];
}
