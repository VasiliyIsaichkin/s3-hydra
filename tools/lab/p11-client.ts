import assert from 'node:assert/strict';
import { join } from 'node:path';

import { signHeaders } from '../../checks/s3s/sigv4';
import { databaseEnvironment } from './database';
import { secrets } from './fixtures';
import { binaries, type Manifest } from './model';
import { command, docker, waitFor } from './system';

export type Entity = { id: string; revision: string; state: string };
export type Pair = { accessKeyId: string; secretAccessKey: string };
export type GeoFixture = { bucket: string; name: string; principal: string; keyId: string; pair: Pair; sources: string[] };
type Session = { cookie: string; csrf: string };
type Reply<T> = { status: number; value: T; cookie?: string };

export async function geoSql(
	m        : Manifest,
	site     : 0 | 1,
	sql      : string,
	database : 'hydra_lab' | 'hydra_p13_unit' | 'hydra_p13_unit_peer' = 'hydra_lab',
): Promise<string> {
	if (!m.geo) throw new Error('geo_required');
	if (!['hydra_lab', 'hydra_p13_unit', 'hydra_p13_unit_peer'].includes(database)) throw new Error('owned_database_required');
	return (
		await docker([
			'exec',
			`${m.project}-${m.geo.sites[site].containerRole}`,
			'psql',
			'-X',
			'-q',
			'-A',
			'-t',
			'-v',
			'ON_ERROR_STOP=1',
			'-U',
			'hydra_lab',
			'-d',
			database,
			'-c',
			"SET search_path=hydra,pg_catalog; DO $projection$ BEGIN IF to_regprocedure('hydra.hydra_bind_projection(bigint,uuid,uuid,bigint)') IS NOT NULL THEN PERFORM hydra.hydra_bind_projection(NULL::bigint,NULL::uuid,NULL::uuid,NULL::bigint); END IF; END $projection$; " +
				sql,
		])
	).trim();
}

export class PeerClient {
	static readonly canaries = new Set<string>();
	static remember(value: unknown) {
		if (!value || typeof value !== 'object') return;
		for (const [name, item] of Object.entries(value)) {
			if (['password', 'secretAccessKey', 'accessKeyId', 'csrfToken'].includes(name) && typeof item === 'string') PeerClient.canaries.add(item);
			else if (item && typeof item === 'object') PeerClient.remember(item);
		}
	}
	readonly sessions = new Map<number, Session>();
	constructor(
		readonly m  : Manifest,
		readonly ca : string,
	) {}
	async api<T = Entity>(site: 0 | 1, path: string, method = 'GET', body?: unknown, revision?: string, idempotencyKey?: string): Promise<Reply<T>> {
		PeerClient.remember(body);

		const origin = `https://localhost:${site === 0 ? this.m.ports.managementLb : this.m.ports.managementTwoLb}`;
		const auth = this.sessions.get(site);
		const r = await fetch(origin + '/api/v1' + path, {
			method,
			tls     : { ca: this.ca },
			headers : {
				origin,
				'content-type': 'application/json',
				...(auth ? { cookie: auth.cookie, 'x-csrf-token': auth.csrf } : {}),
				...(method !== 'GET' ? { 'idempotency-key': idempotencyKey ?? crypto.randomUUID() } : {}),
				...(revision ? { 'if-match': `"${revision}"` } : {}),
			},
			body   : body === undefined ? undefined : JSON.stringify(body),
			signal : AbortSignal.timeout(20000),
		});
		const text = await r.text();

		const value = (text ? JSON.parse(text) : null) as T;

		PeerClient.remember(value);

		const cookie = r.headers.get('set-cookie')?.split(';')[0];

		if (cookie) PeerClient.canaries.add(cookie.split('=').slice(1).join('='));
		return { status: r.status, value, cookie };
	}
	async login(site: 0 | 1, login: string, password: string) {
		const r = await this.api<{ csrfToken: string }>(site, '/auth/login', 'POST', { login, password });

		assert.equal(r.status, 200, 'peer login');
		assert(r.cookie, 'peer session cookie');
		this.sessions.set(site, { cookie: r.cookie, csrf: r.value.csrfToken });
	}
	async s3(
		site   : 0 | 1,
		pair   : Pair,
		bucket : string,
		key    : string,
		method = 'GET',
		body?: string | Uint8Array,
		query = '',
		headers: Record<string, string> = {},
	) {
		if (key.split('/').some((segment) => segment === '.' || segment === '..')) throw new Error('peer_fixture_dot_segments_require_raw_client');

		const url = new URL(
			`/${bucket}${key ? '/' + key.split('/').map(encodeURIComponent).join('/') : ''}${query}`,
			`https://localhost:${site === 0 ? this.m.ports.s3Lb : this.m.ports.s3TwoLb}`,
		);
		const signed = signHeaders({ method, url, accessKey: pair.accessKeyId, secretKey: pair.secretAccessKey, body, headers });

		return fetch(signed.url, {
			method,
			tls     : { ca: this.ca },
			headers : signed.headers,
			body    : body instanceof Uint8Array ? new Uint8Array(body) : body,
			signal  : AbortSignal.timeout(20000),
		});
	}
	async operation(id: string) {
		await waitFor(
			async () => {
				const r = await this.api(0, `/operations/${id}`);

				assert.equal(r.status, 200, 'operation status');

				if (r.value.state === 'failed' || r.value.state === 'blocked') throw new Error('peer_setup_operation_failed');
				return r.value.state === 'succeeded';
			},
			'peer source operation',
			120000,
		);
	}
	async caughtUp() {
		await waitFor(
			async () => {
				const value = await geoSql(
					this.m,
					0,
					"SELECT last_sequence::text||':'||(SELECT count(*) FROM outbox_event WHERE publication_seq IS NULL)::text FROM publication_state",
				);
				const [published, pending] = value.split(':');

				if (pending !== '0') return false;

				const applied = await geoSql(this.m, 1, `SELECT applied_seq::text FROM peer_state WHERE remote_site_id='${this.m.geo!.sites[0].id}'`);

				return applied !== '' && BigInt(applied) >= BigInt(published);
			},
			'peer apply prefix',
			60000,
		);
	}
	async replicated(bucket: string, key: string) {
		const hex = Buffer.from(key).toString('hex');

		await waitFor(
			async () =>
				(await geoSql(
					this.m,
					0,
					`SELECT NOT EXISTS(SELECT 1 FROM bucket_source b JOIN object_head h ON h.bucket_id=b.bucket_id LEFT JOIN replica_state p ON p.revision_id=h.head_revision_id AND p.source_id=b.source_id WHERE b.bucket_id='${bucket}' AND h.key_bytes=decode('${hex}','hex') AND b.desired_enabled AND p.state IS DISTINCT FROM 'verified') AND EXISTS(SELECT 1 FROM object_head WHERE bucket_id='${bucket}' AND key_bytes=decode('${hex}','hex'))`,
				)) === 't',
			'known verified copies',
			60000,
		);

		await this.caughtUp();
	}
}

export async function bootstrapPeer(m: Manifest): Promise<PeerClient> {
	if (!m.geo) throw new Error('geo_required');

	assert.notEqual(
		await geoSql(m, 0, 'SELECT system_identifier::text FROM pg_control_system()'),
		await geoSql(m, 1, 'SELECT system_identifier::text FROM pg_control_system()'),
		'PG clusters are independent',
	);

	for (const site of [0, 1] as const) {
		assert.equal(await geoSql(m, site, 'SELECT count(*) FROM ui_user'), '0', 'replication precedes users');
		assert.equal(await geoSql(m, site, 'SELECT id::text FROM hydra.installation'), m.installationId, 'common installation');
	}

	const path = join(m.directory, 'private/p11-admin.json');
	const admin = { login: 'p11-admin', password: 'P11-' + crypto.randomUUID() + '-local' };

	await Bun.write(path, JSON.stringify(admin));

	await command([binaries.hydra, 'bootstrap-admin', '--config', join(m.directory, 'migration.json')], {
		env: { ...(await databaseEnvironment(m)), HYDRA_LAB_LOGIN: admin.login, HYDRA_LAB_PASSWORD: admin.password },
	});

	await waitFor(async () => (await geoSql(m, 1, 'SELECT count(*) FROM ui_user')) === '1', 'peer user', 60000);

	const client = new PeerClient(m, await Bun.file(join(m.directory, 'private/ca.crt')).text());

	await client.login(0, admin.login, admin.password);
	await client.login(1, admin.login, admin.password);

	let standbyBootstrapRejected = false;

	try {
		await command([binaries.hydra, 'bootstrap-admin', '--config', join(m.directory, 'migration-2.json')], {
			env: { ...(await databaseEnvironment(m, 2)), HYDRA_LAB_LOGIN: admin.login, HYDRA_LAB_PASSWORD: admin.password },
		});
	} catch {
		standbyBootstrapRejected = true;
	}

	assert(standbyBootstrapRejected, 'standby cannot bootstrap an independent administrator');
	assert.equal(await geoSql(m, 1, 'SELECT count(*) FROM ui_user'), '1');

	return client;
}

export async function setupPeer(client: PeerClient): Promise<GeoFixture> {
	const s = await secrets(client.m),
		name = 'p11-acceptance';
	const bucket = await client.api(0, '/buckets', 'POST', { name, displayName: 'P11', policy: { conflictMode: 'primary_site', versioningMode: 'disabled' } });

	assert.equal(bucket.status, 201, 'peer bucket');

	const credential = await client.api(0, '/credentials', 'POST', {
		name              : 'P11 fixtures',
		keyPair           : { accessKeyId: s.s3Access, secretAccessKey: s.s3Secret },
		clientPrincipalId : null,
	});

	assert.equal(credential.status, 201, 'peer credential');

	const sources: string[] = [];

	for (const source of client.m.sources) {
		const created = await client.api(0, '/sources', 'POST', {
			name            : source.route,
			endpoint        : source.origin,
			bucketName      : source.bucket,
			region          : 'us-east-1',
			addressingStyle : 'path',
			credentialId    : credential.value.id,
			verifyTls       : true,
		});

		assert.equal(created.status, 202, 'peer source');
		await client.operation(created.value.id);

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

		assert.equal(attach.status, 202, 'peer attach');
		await client.operation(attach.value.id);
	}

	const grants = [{ bucketId: bucket.value.id, mode: 'simple', access: 'read_write' }];
	const principal = await client.api(0, '/principals', 'POST', { name: 'P11 client', grants });

	assert.equal(principal.status, 201, 'peer principal');

	const key = await client.api<{ key: Entity; sensitive: Pair }>(0, '/keys', 'POST', { name: 'P11 own', principalId: principal.value.id, grants });

	assert.equal(key.status, 201, 'peer key');

	const fixture = { bucket: bucket.value.id, name, principal: principal.value.id, keyId: key.value.key.id, pair: key.value.sensitive, sources };

	await Bun.write(join(client.m.directory, 'private/p11-client.json'), JSON.stringify(fixture));
	await client.caughtUp();

	return fixture;
}
