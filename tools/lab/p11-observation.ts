import assert from 'node:assert/strict';

import { PeerClient, geoSql, type GeoFixture } from './p11-client';
import { peerNative } from './p11-native';

export async function peerObservation(c: PeerClient, f: GeoFixture): Promise<string[]> {
	const path = `/buckets/${f.bucket}/sources/${f.sources[0]}`;
	const old = await c.api(0, path);

	assert.equal(old.status, 200);
	assert.equal((await c.api(0, path, 'PATCH', { observeExternal: true }, old.value.revision)).status, 200);

	const reconcile = async () => {
		const state = await c.api(0, path),
			r = await c.api(0, path + '/reconcile', 'POST', {}, state.value.revision);

		assert.equal(r.status, 202);
		await c.operation(r.value.id);
	};

	await reconcile(); // OFF->ON baseline accepts no accumulated external changes.

	const key = 'p11-external-' + crypto.randomUUID() + '.jpg';
	const put = await peerNative(c, 0, c.m.sources[0].bucket, key, 'PUT', 'external bytes');

	assert.equal(put.status, 200);
	await put.arrayBuffer();
	await reconcile();
	await c.replicated(f.bucket, key);

	const r = await c.s3(1, f.pair, f.name, key);

	assert.equal(r.status, 200);
	assert.equal(await r.text(), 'external bytes');

	const hex = Buffer.from(key).toString('hex');

	assert.equal(
		await geoSql(
			c.m,
			1,
			`SELECT r.origin_site IS NULL AND r.origin_source_id='${f.sources[0]}'::uuid FROM object_revision r JOIN object_head h ON h.head_revision_id=r.id WHERE h.bucket_id='${f.bucket}' AND h.key_bytes=decode('${hex}','hex')`,
		),
		't',
		'external author is the native source',
	);

	assert(BigInt(await geoSql(c.m, 1, "SELECT count(*) FROM inbox_event WHERE record_kind='observed_change' AND state='applied'")) > 0n);

	return ['T11-CATALOG:observed-change'];
}
