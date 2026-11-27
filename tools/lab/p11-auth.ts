import assert from 'node:assert/strict';

import { PeerClient, geoSql, type GeoFixture, type Entity, type Pair } from './p11-client';
import { waitFor } from './system';

export async function peerAuth(client: PeerClient, f: GeoFixture): Promise<string[]> {
	const login = 'p11-reader-' + crypto.randomUUID().slice(0, 8),
		password = 'P11-reader-' + crypto.randomUUID();
	const created = await client.api(0, '/users', 'POST', { login, displayName: 'P11 reader', role: 'read_only', enabled: true, password });

	assert.equal(created.status, 201, 'create reader');
	await client.caughtUp();

	const reader = new PeerClient(client.m, client.ca);

	await reader.login(1, login, password);

	for (const path of ['/status', '/sites', `/sites/${client.m.geo!.sites[0].id}`, `/buckets/${f.bucket}`])
		assert.equal((await reader.api(1, path)).status, 200, 'reader safe GET');

	for (const path of ['/keys', '/credentials', `/keys/${f.keyId}`]) {
		const r = await reader.api(1, path);

		assert.equal(r.status, 403, 'reader cannot obtain keys/credentials');
		assert(!JSON.stringify(r.value).includes(f.pair.secretAccessKey), 'error has no secret');
	}

	const denied = await reader.api(1, `/keys/${f.keyId}/reveal`, 'POST', { reason: 'must be denied' });

	assert.equal(denied.status, 403, 'reader reveal denied');

	const rootSession = client.sessions.get(0)!,
		secondarySession = client.sessions.get(1)!;

	assert(rootSession.cookie !== secondarySession.cookie, 'independent session tokens');
	client.sessions.set(1, rootSession);

	try {
		assert.equal((await client.api(1, '/status')).status, 401, 'sessions are not replicated');
	} finally {
		client.sessions.set(1, secondarySession);
	}

	const grants = [{ bucketId: f.bucket, mode: 'simple', access: 'read_write' }];
	const key = await client.api<{ key: Entity; sensitive: Pair }>(0, '/keys', 'POST', { name: 'P11 revoke', principalId: f.principal, grants });

	assert.equal(key.status, 201, 'create revocation key');
	await client.caughtUp();

	const read = await client.s3(1, key.value.sensitive, f.name, 'p11-multipart.jpg');

	assert.equal(read.status, 200, 'replicated key usable');
	await read.arrayBuffer();

	const current = await client.api(0, `/keys/${key.value.key.id}`);

	assert.equal((await client.api(0, `/keys/${key.value.key.id}`, 'DELETE', {}, current.value.revision)).status, 204, 'revoke primary');
	await client.caughtUp();
	assert.equal((await client.s3(1, key.value.sensitive, f.name, 'p11-multipart.jpg')).status, 403, 'applied revoke invalidates S3 auth');

	const revoked = await client.api(0, `/keys/${key.value.key.id}`);

	assert.equal(
		(await client.api(0, `/keys/${key.value.key.id}`, 'PATCH', { name: 'Renamed after revoke' }, revoked.value.revision)).status,
		200,
		'rename revoked key',
	);

	await client.caughtUp();
	assert.equal((await client.s3(1, key.value.sensitive, f.name, 'p11-multipart.jpg')).status, 403, 'rename cannot resurrect revoke');

	const user = await client.api(0, `/users/${created.value.id}`);

	assert.equal((await client.api(0, `/users/${created.value.id}`, 'PATCH', { role: 'full_access' }, user.value.revision)).status, 200);
	await client.caughtUp();
	assert.equal((await reader.api(1, '/status')).status, 401, 'role update invalidates existing session');
	await reader.login(1, login, password);
	assert.equal((await reader.api(1, '/keys')).status, 200, 'new full access visible');

	await waitFor(
		async () =>
			BigInt(
				await geoSql(
					client.m,
					0,
					`SELECT count(*) FROM inbox_event WHERE sender_site='${client.m.geo!.sites[1].id}' AND record_kind='capability_requirement' AND state='applied'`,
				),
			) > 0n,
		'returned first-use',
		60000,
	);

	assert.equal(
		await geoSql(client.m, 0, `SELECT count(*) FROM outbox_event WHERE producer_site IS DISTINCT FROM '${client.m.geo!.sites[0].id}'::uuid`),
		'0',
		'received records are not echoed',
	);

	return ['T11-AUTH:roles', 'T11-AUTH:revocation', 'T11-AUTH:rename-no-resurrection', 'T11-AUTH:first-use-return'];
}
