import assert from 'node:assert/strict';
import { join } from 'node:path';

import { PeerClient, type Entity, type GeoFixture, type Pair, geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { partition, selectPrimary } from './p12-foreground';

export async function autonomousControl(client: AutonomousClient, f: GeoFixture) {
	const admin = (await Bun.file(join(client.m.directory, 'private/p11-admin.json')).json()) as { login: string; password: string };
	const cases: string[] = [];
	const password = 'P12-control-' + crypto.randomUUID();
	const extraLogin = 'p12-extra-' + crypto.randomUUID().slice(0, 8);
	const extra = await client.api(0, '/users', 'POST', {
		login       : extraLogin,
		displayName : 'Второй администратор',
		role        : 'full_access',
		password,
		enabled: true,
	});

	assert.equal(extra.status, 201);
	await client.bothCaughtUp();

	const other = new PeerClient(client.m, client.ca);

	await other.login(1, extraLogin, password);

	const rootId = await geoSql(client.m, 0, `SELECT id::text FROM ui_user WHERE normalized_login='${admin.login}'`);

	await partition(client, false);

	try {
		const a = await client.api(0, '/users/' + extra.value.id),
			b = await other.api(1, '/users/' + rootId);

		assert.equal((await client.api(0, '/users/' + extra.value.id, 'PATCH', { enabled: false }, a.value.revision)).status, 200);
		assert.equal((await other.api(1, '/users/' + rootId, 'PATCH', { enabled: false }, b.value.revision)).status, 200);
	} finally {
		await partition(client, true);
	}

	await client.bothCaughtUp();

	for (const site of [0, 1] as const) {
		await client.login(site, admin.login, admin.password);
		assert.equal(await geoSql(client.m, site, "SELECT count(*) FROM ui_user WHERE role='full_access' AND state='active' AND NOT deleted"), '1');
		assert.equal(await geoSql(client.m, site, `SELECT state FROM ui_user WHERE id='${rootId}'`), 'active');
	}

	cases.push('T12-CONTROL:last-admin');

	const users: { id: string; login: string }[] = [];

	for (const index of [0, 1]) {
		const login = 'p12-reader-' + crypto.randomUUID().slice(0, 8);
		const r = await client.api(0, '/users', 'POST', { login, displayName: 'Читатель ' + index, role: 'read_only', password, enabled: true });

		assert.equal(r.status, 201);
		users.push({ id: r.value.id, login });
	}

	await client.bothCaughtUp();

	const reader = new PeerClient(client.m, client.ca);

	await reader.login(1, users[0].login, password);

	for (const path of ['/status', '/sites', `/buckets/${f.bucket}`]) assert.equal((await reader.api(1, path)).status, 200);
	for (const path of ['/keys', '/credentials', `/keys/${f.keyId}`]) assert.equal((await reader.api(1, path)).status, 403);
	assert.equal((await reader.api(1, `/sites/${client.m.geo!.sites[1].id}/primary`, 'POST', { reason: 'Проверка роли' })).status, 403);

	const name = 'p12-shared-' + crypto.randomUUID().slice(0, 8);

	await partition(client, false);

	try {
		for (const site of [0, 1] as const) {
			const old = await client.api(site, '/users/' + users[site].id);

			assert.equal((await client.api(site, '/users/' + users[site].id, 'PATCH', { login: name }, old.value.revision)).status, 200);
		}
	} finally {
		await partition(client, true);
	}

	await client.bothCaughtUp();

	for (const site of [0, 1] as const) {
		assert.equal(await geoSql(client.m, site, `SELECT normalized_login FROM ui_user WHERE id='${users[0].id}'`), name);
		assert.equal(await geoSql(client.m, site, `SELECT normalized_login FROM ui_user WHERE id='${users[1].id}'`), users[1].login);
		assert.equal(await geoSql(client.m, site, "SELECT count(*) FROM peer_state WHERE mode='manual_rejoin_required'"), '0');
	}

	const userPath = '/users/' + users[0].id;

	for (const site of [0, 1] as const) {
		const old = await client.api(site, userPath);

		assert.equal((await client.api(site, userPath, 'PATCH', { displayName: 'Причинный потомок ' + site }, old.value.revision)).status, 200);
		await client.bothCaughtUp();
	}

	assert.equal((await client.api<Entity & { displayName: string }>(0, userPath)).value.displayName, 'Причинный потомок 1');
	cases.push('T12-CONTROL:namespaces', 'T12-CONTROL:causal-primary-time', 'T12-CONTROL:changed-fields');

	const passwords = ['P12-password-A-' + crypto.randomUUID(), 'P12-password-B-' + crypto.randomUUID()];

	await partition(client, false);

	try {
		for (const site of [0, 1] as const) {
			const old = await client.api(site, userPath);

			assert.equal((await client.api(site, userPath + '/password', 'POST', { newPassword: passwords[site] }, old.value.revision)).status, 204);
		}
	} finally {
		await partition(client, true);
	}

	await client.bothCaughtUp();
	assert.equal((await reader.api(1, '/status')).status, 401, 'remote password invalidates preexisting session');

	for (const site of [0, 1] as const) {
		const fresh = new PeerClient(client.m, client.ca);

		await fresh.login(site, name, passwords[0]);

		assert.equal(
			(await fresh.api(site, '/auth/login', 'POST', { login: name, password: passwords[1] })).status,
			401,
			'primary password wins concurrent latest secondary',
		);
	}

	const grants = [{ bucketId: f.bucket, mode: 'simple', access: 'read_write' }];
	const key = await client.api<{ key: Entity; sensitive: Pair }>(0, '/keys', 'POST', { name: 'P12 revoke', principalId: f.principal, grants });

	assert.equal(key.status, 201);
	await client.bothCaughtUp();

	const keyPath = '/keys/' + key.value.key.id;

	await partition(client, false);

	try {
		const a = await client.api(0, keyPath),
			b = await client.api(1, keyPath);

		assert.equal((await client.api(0, keyPath, 'DELETE', {}, a.value.revision)).status, 204);
		assert.equal((await client.api(1, keyPath, 'PATCH', { name: 'Параллельное переименование' }, b.value.revision)).status, 200);
	} finally {
		await partition(client, true);
	}

	await client.bothCaughtUp();

	for (const site of [0, 1] as const) {
		const r = await client.s3(site, key.value.sensitive, f.name, 'p12-revoked-' + crypto.randomUUID(), 'PUT', 'must be denied');

		assert.equal(r.status, 403);
		await r.arrayBuffer();

		const status = await client.api<{ replication: { convergence: { countLimit: string; blockedControl: unknown[] } } }>(site, '/status');

		assert.equal(status.value.replication.convergence.countLimit, '1000');
		assert(status.value.replication.convergence.blockedControl.length > 0);
	}

	cases.push('T12-AUTH:password-revoke', 'T12-AUTH:roles-canaries', 'T12-AUTH:local-generation');

	const target = client.m.geo!.sites[0].id,
		old = await client.api(1, '/sites/' + target),
		idem = crypto.randomUUID();
	const first = await client.api(1, `/sites/${target}/primary`, 'POST', { reason: 'Повтор команды P12' }, old.value.revision, idem);

	assert.equal(first.status, 202);

	const repeated = await client.api(1, `/sites/${target}/primary`, 'POST', { reason: 'Повтор команды P12' }, old.value.revision, idem);

	assert.equal(repeated.status, 202);
	assert.deepEqual(repeated.value, first.value);
	assert.equal((await client.api(1, `/sites/${target}/primary`, 'POST', { reason: 'Старый ETag' }, old.value.revision)).status, 412);
	await client.bothCaughtUp();
	await partition(client, false);

	try {
		for (const site of [0, 1] as const) {
			const id = client.m.geo!.sites[site].id,
				old = await client.api(site, '/sites/' + id);

			assert.equal((await client.api(site, `/sites/${id}/primary`, 'POST', { reason: 'Конкурентное назначение P12' }, old.value.revision)).status, 202);
		}
	} finally {
		await partition(client, true);
	}

	await client.bothCaughtUp();

	for (const site of [0, 1] as const)
		assert.equal((await client.api<Entity & { primary: boolean }>(site, `/sites/${client.m.geo!.sites[1].id}`)).value.primary, true);

	await selectPrimary(client, 0, 0);
	cases.push('T12-PRIMARY:cas-idempotency', 'T12-PRIMARY:latest-command', 'T12-PRIMARY:divergent-hello');

	return cases;
}
