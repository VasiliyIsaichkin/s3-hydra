import assert from 'node:assert/strict';

import { type GeoFixture, geoSql, PeerClient } from './p11-client';
import { type AutonomousClient } from './p12-client';
import { element } from './p12-multipart';
import { assertSecretOutputAbsent } from './secret-output';

/** Model the effective-mode cache of a freshly applied peer projection. */
export async function firstMultipartAfterReplicatedPolicy(client: AutonomousClient, f: GeoFixture) {
	assert.equal(client.m.profile, 'geo');
	assert.equal(client.m.sourceFixture, 'minio');
	assert(client.m.sources.every((s) => new URL(s.origin).hostname === 'localhost'));
	await client.bothCaughtUp();
	assert.equal(await geoSql(client.m, 1, `SELECT versioning_mode FROM bucket_policy WHERE bucket_id='${f.bucket}'`), 'on');
	await geoSql(client.m, 1, `UPDATE bucket_policy SET effective_versioning='never_enabled' WHERE bucket_id='${f.bucket}'`);

	const key = 'p13-first-multipart-' + crypto.randomUUID();
	const response = await client.s3(1, f.pair, f.name, key, 'POST', undefined, '?uploads');
	const body = await response.text();

	assertSecretOutputAbsent(body, [...PeerClient.canaries]);
	assert.equal(response.status, 200, 'first multipart validates replicated versioning evidence: ' + body.slice(0, 512));

	const upload = element(body, 'UploadId');

	try {
		assert.equal(await geoSql(client.m, 1, `SELECT effective_versioning FROM bucket_policy WHERE bucket_id='${f.bucket}'`), 'enabled');
	} finally {
		const aborted = await client.s3(1, f.pair, f.name, key, 'DELETE', undefined, '?uploadId=' + encodeURIComponent(upload));

		await aborted.arrayBuffer();
		assert.equal(aborted.status, 204);
	}

	await client.bothCaughtUp();

	return ['HTTP:replicated_policy_first_multipart'];
}
