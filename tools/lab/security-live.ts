import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { databaseEnvironment } from './database';
import { secrets } from './fixtures';
import { binaries, dockerContext, root, type Manifest } from './model';
import { readManifest, docker, waitFor } from './system';
type Data = Record<string, unknown>;
type Session = { cookie: string; csrf: string; user: Data };
type Reply = { status: number; data: Data; headers: Headers; text: string };

const object = (value: unknown) => value as Data;

export async function securityLive(manifest: Manifest) {
	const ca = await readFile(join(manifest.directory, 'private/ca.crt'), 'utf8');
	const origin = `https://localhost:${manifest.ports.managementLb}`;
	const evidence: { name: string; status: string }[] = [];
	const canaries = [
		'synthetic-bootstrap-password-canary',
		'synthetic-readonly-password-canary',
		'synthetic-admin-two-password-canary',
		'synthetic-provider-secret-canary',
	];
	const observed: string[] = [];
	const request = async (method: string, path: string, body?: Data, session?: Session, extra: Record<string, string> = {}): Promise<Reply> => {
		const headers = {
			'content-type': 'application/json',
			origin,
			'idempotency-key': crypto.randomUUID(),
			...(session ? { cookie: session.cookie, 'x-csrf-token': session.csrf } : {}),
			...extra,
		};
		const response = await fetch(origin + '/api/v1' + path, {
			method,
			headers,
			body   : body === undefined ? undefined : JSON.stringify(body),
			tls    : { ca, rejectUnauthorized: true },
			signal : AbortSignal.timeout(10000),
		});
		const text = await response.text();

		return { status: response.status, headers: response.headers, text, data: text ? (JSON.parse(text) as Data) : {} };
	};
	const safe = (reply: Reply, status: number) => {
		assert.equal(reply.status, status, `HTTP expected ${status}, actual ${reply.status}, code ${reply.data.code ?? 'none'}`);
		assert.equal(reply.headers.get('cache-control'), 'no-store');
		observed.push(reply.text);

		return reply.data;
	};
	const check = async (name: string, work: () => Promise<void>) => {
		await work();
		evidence.push({ name, status: 'PASS' });
		console.log(`PASS ${name}`);
	};
	const login = async (name: string, password: string): Promise<Session> => {
		const reply = await request('POST', '/auth/login', { login: name, password });

		assert.equal(reply.status, 200, `login ${reply.status} ${reply.data.code ?? ''}`);

		const cookie = reply.headers.get('set-cookie')!;

		for (const flag of ['Secure', 'HttpOnly', 'SameSite=Strict', 'Path=/', 'Max-Age=28800']) assert.ok(cookie.includes(flag));
		assert.ok(!cookie.includes('Domain='));

		const csrf = String(reply.data.csrfToken);

		canaries.push(cookie.split(';')[0].split('=')[1], csrf);

		return { cookie: cookie.split(';')[0], csrf, user: object(reply.data.user) };
	};
	const values = await secrets(manifest);
	const restart = async () => {
		for (let index = 0; index < manifest.ports.hydra.length; index++) {
			const result = await fetch(`http://127.0.0.1:${manifest.ports.control}/restart`, {
				method  : 'POST',
				headers : { authorization: `Bearer ${values.controlToken}`, 'content-type': 'application/json' },
				body    : JSON.stringify({ index }),
				signal  : AbortSignal.timeout(15000),
			});

			assert.equal(result.status, 200);
		}
	};
	const env = { ...process.env, ...(await databaseEnvironment(manifest)), HYDRA_LAB_LOGIN: 'bootstrap-admin', HYDRA_LAB_PASSWORD: canaries[0] };

	await check('bootstrap-repeat-retains-first-password', async () => {
		for (const password of [canaries[0], 'synthetic-ignored-bootstrap-password']) {
			const child = Bun.spawn([binaries.hydra, 'bootstrap-admin', '--config', join(manifest.directory, 'hydra-0.json')], {
				env         : { ...env, HYDRA_LAB_PASSWORD: password },
				stdout      : 'pipe',
				stderr      : 'pipe',
				windowsHide : true,
			});
			const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

			assert.equal(code, 0, 'bootstrap failed');
			observed.push(out, err);
		}
	});

	const admin = await login('bootstrap-admin', canaries[0]);

	await check('shared-session-two-native-instances-csrf-stable', async () => {
		const upstreams = new Set<string>();

		for (let i = 0; i < 6; i++) {
			const r = await request('GET', '/auth/session', undefined, admin);

			assert.equal(r.status, 200);
			assert.equal(r.data.csrfToken, admin.csrf);
			assert.equal(object(r.data.user).id, admin.user.id);
			upstreams.add(r.headers.get('x-hydra-lab-upstream')!);
		}

		assert.equal(upstreams.size, 2);
	});

	await check('origin-host-forgery-csrf-cas-and-request-shapes', async () => {
		safe(
			await request('POST', '/auth/login', { login: 'bootstrap-admin', password: canaries[0] }, undefined, {
				origin : 'https://evil.invalid',
				host   : new URL(origin).host,
			}),
			403,
		);

		safe(await request('POST', '/users', {}, admin, { origin: 'null' }), 403);
		safe(await request('POST', '/users', {}, admin, { 'x-csrf-token': 'forged' }), 403);
		safe(await request('POST', '/users', { login: 'a', password: canaries[1], displayName: 'a', role: 'full_access', unknown: true }, admin), 400);
		safe(await request('PATCH', '/users/' + admin.user.id, { displayName: 'Name' }, admin), 428);
		safe(await request('PATCH', '/users/' + admin.user.id, { displayName: 'Name' }, admin, { 'if-match': '"stale"' }), 412);
		safe(await request('POST', '/principals', { name: 'p', grants: [] }, admin, { 'idempotency-key': 'not-a-uuid' }), 400);
	});

	const readonly = safe(
		await request('POST', '/users', { login: 'readonly', displayName: 'Читатель', role: 'read_only', password: canaries[1] }, admin),
		201,
	);
	const second = safe(await request('POST', '/users', { login: 'admin-two', displayName: 'Второй', role: 'full_access', password: canaries[2] }, admin), 201);
	const reader = await login('readonly', canaries[1]);
	const adminTwo = await login('admin-two', canaries[2]);
	const bucket = crypto.randomUUID();

	await docker(['exec', '-i', `${manifest.project}-pg`, 'psql', '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', 'hydra_lab'], {
		input: `INSERT INTO hydra.virtual_bucket(id,client_name) VALUES('${bucket}','${bucket}');`,
	});

	const grants = [{ bucketId: bucket, mode: 'simple', access: 'read_write' }];

	let principal = safe(await request('POST', '/principals', { name: 'Клиент', grants }, admin), 201);

	const ownCreated = await request('POST', '/keys', { name: 'Own', principalId: principal.id, grants }, admin);

	assert.equal(ownCreated.status, 201);

	const ownKey = object(ownCreated.data.key);

	canaries.push(String(object(ownCreated.data.sensitive).secretAccessKey));

	const credential = safe(
		await request(
			'POST',
			'/credentials',
			{ name: 'Провайдер', keyPair: { accessKeyId: 'synthetic-provider-id', secretAccessKey: canaries[3] }, clientPrincipalId: principal.id },
			admin,
		),
		201,
	);

	await check('read-only-every-implemented-sensitive-path-before-uuid-lookup', async () => {
		const paths: [string, string][] = [
			...['users', 'principals', 'keys', 'credentials'].flatMap(
				(k) =>
					[
						['GET', `/${k}`],
						['POST', `/${k}`],
					] as [string, string][],
			),
			...[
				['users', readonly.id],
				['principals', principal.id],
				['keys', ownKey.id],
				['credentials', credential.id],
			].flatMap(
				([k, id]) =>
					[
						['GET', `/${k}/${id}`],
						['PATCH', `/${k}/${id}`],
					] as [string, string][],
			),
			['POST', `/users/${readonly.id}/password`],
			['DELETE', `/principals/${principal.id}`],
			['DELETE', `/keys/${ownKey.id}`],
			['DELETE', `/credentials/${credential.id}`],
			['POST', `/keys/${ownKey.id}/reveal`],
			['POST', `/credentials/${credential.id}/reveal`],
			['PATCH', '/settings'],
			['POST', '/auth/password'],
		];

		for (const [method, path] of paths) safe(await request(method, path, method === 'GET' ? undefined : {}, reader), 403);
		safe(await request('GET', '/settings', undefined, reader), 200);
	});

	await check('full-access-positive-resource-get-list-update', async () => {
		for (const [kind, id] of [
			['users', readonly.id],
			['principals', principal.id],
			['keys', ownKey.id],
			['credentials', credential.id],
		]) {
			safe(await request('GET', `/${kind}`, undefined, admin), 200);
			safe(await request('GET', `/${kind}/${id}`, undefined, admin), 200);
		}

		principal = safe(
			await request('PATCH', `/principals/${principal.id}`, { name: 'Обновлённый клиент' }, admin, { 'if-match': `"${principal.revision}"` }),
			200,
		);
	});

	await check('password-idempotency-secret-change-detected', async () => {
		const key = crypto.randomUUID();
		const body = { login: 'idem-user', displayName: 'Повтор', role: 'read_only', password: 'synthetic-idem-password-canary' };

		canaries.push(body.password);

		const first = safe(await request('POST', '/users', body, admin, { 'idempotency-key': key }), 201);
		const replay = safe(await request('POST', '/users', body, admin, { 'idempotency-key': key }), 201);

		assert.equal(first.id, replay.id);
		safe(await request('POST', '/users', { ...body, password: 'different-idem-password' }, admin, { 'idempotency-key': key }), 409);
		safe(await request('POST', '/users', body, reader, { 'idempotency-key': key }), 403);
	});

	await check('credential-metadata-reveal-collision-and-rotation', async () => {
		const revealed = await request('POST', `/credentials/${credential.id}/reveal`, { reason: 'Проверка' }, admin, {
			'if-match': `"${credential.revision}"`,
		});

		assert.equal(revealed.status, 200);
		assert.equal(revealed.headers.get('cache-control'), 'no-store');
		assert.equal(revealed.data.secretAccessKey, canaries[3]);

		safe(
			await request(
				'POST',
				'/credentials',
				{ name: 'Коллизия', keyPair: { accessKeyId: 'synthetic-provider-id', secretAccessKey: 'other-secret' } },
				admin,
			),
			409,
		);

		safe(await request('PATCH', `/credentials/${credential.id}`, { name: 'Новое имя' }, admin, { 'if-match': `"${credential.revision}"` }), 202);
		safe(await request('GET', `/credentials/${credential.id}`, undefined, admin), 200);
	});

	await check('native-restart-keyring-rotation-missing-old-and-wrong-kek', async () => {
		const metadata = safe(await request('GET', `/credentials/${credential.id}`, undefined, admin), 200);
		const oldRing = structuredClone(values.keyring);
		const newId = crypto.randomUUID();
		const newKey = Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64');

		canaries.push(newKey);

		const combined = { version: 1, activeKeyId: newId, keys: { ...oldRing.keys, [newId]: newKey } };
		const install = async (keyring: typeof values.keyring) => {
			await writeFile(join(manifest.directory, 'private/secrets.json'), JSON.stringify({ ...values, keyring }), { mode: 0o600 });
			await restart();
		};
		const reveal = () => request('POST', `/credentials/${credential.id}/reveal`, { reason: 'Ротация' }, admin, { 'if-match': `"${metadata.revision}"` });

		try {
			await install({ version: 1, activeKeyId: newId, keys: { [newId]: newKey } });

			const missing = await reveal();

			safe(missing, 503);
			assert.equal(missing.data.code, 'MasterKeyUnavailable');

			const session = await request('GET', '/auth/session', undefined, admin);

			assert.equal(session.status, 200);
			assert.equal(session.data.csrfToken, admin.csrf);
			await install(combined);
			assert.equal((await reveal()).data.secretAccessKey, canaries[3]);

			await waitFor(
				async () =>
					(await docker([
						'exec',
						`${manifest.project}-pg`,
						'psql',
						'-X',
						'-At',
						'-U',
						'hydra_lab',
						'-d',
						'hydra_lab',
						'-c',
						`SELECT count(*) FROM hydra.encrypted_secret WHERE key_id<>'${newId}'`,
					])) === '0',
				'credential rewrap',
				45000,
			);

			await install({ version: 1, activeKeyId: newId, keys: { [newId]: newKey } });
			assert.equal((await reveal()).data.secretAccessKey, canaries[3]);

			const wrong = Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64');

			canaries.push(wrong);
			await install({ version: 1, activeKeyId: newId, keys: { [newId]: wrong } });
			safe(await reveal(), 503);
		} finally {
			await install(combined);
		}

		assert.equal((await reveal()).data.secretAccessKey, canaries[3]);
	});

	await check('pagination-generation-expiry', async () => {
		const page = safe(await request('GET', '/users?pageSize=1', undefined, admin), 200);

		assert.ok(page.nextCursor);
		safe(await request('GET', '/users?cursor=' + page.nextCursor, undefined, admin), 200);
		safe(await request('POST', '/users', { login: 'page-user', displayName: 'Страница', role: 'read_only', password: canaries[1] }, admin), 201);
		safe(await request('GET', '/users?cursor=' + page.nextCursor, undefined, admin), 409);
	});

	await check('last-two-admin-concurrent-demotion-positive-control', async () => {
		const responses = await Promise.all([
			request('PATCH', `/users/${admin.user.id}`, { role: 'read_only' }, admin, { 'if-match': `"${admin.user.revision}"` }),
			request('PATCH', `/users/${second.id}`, { role: 'read_only' }, adminTwo, { 'if-match': `"${second.revision}"` }),
		]);

		assert.deepEqual(responses.map((r) => r.status).sort(), [200, 409]);
		responses.forEach((r) => observed.push(r.text));

		const demoted = responses[0].status === 200 ? admin : adminTwo;

		safe(await request('GET', '/auth/session', undefined, demoted), 401);
	});

	await check('logout-revokes-shared-session', async () => {
		safe(await request('POST', '/auth/logout', undefined, reader), 204);
		safe(await request('GET', '/auth/session', undefined, reader), 401);
	});

	await check('failed-login-five-per-login-shared-between-processes', async () => {
		for (let i = 0; i < 5; i++) safe(await request('POST', '/auth/login', { login: 'unknown-canary-login', password: 'wrong' }), 401);
		safe(await request('POST', '/auth/login', { login: 'unknown-canary-login', password: 'wrong' }), 429);
	});

	await check('no-secrets-in-public-files-logs-safe-dtos-errors', async () => {
		const files = [
			'manifest.json',
			'compose.json',
			'migration.json',
			'coordinator.log',
			'caddy.log',
			...manifest.ports.hydra.flatMap((_, i) => [`hydra-${i}.log`, `hydra-${i}.json`]),
		];
		const publicText = (await Promise.all(files.map((f) => readFile(join(manifest.directory, f), 'utf8')))).join('\n') + observed.join('\n');
		const pg = Bun.spawn(['docker', '--context', dockerContext, 'logs', `${manifest.project}-pg`], { stdout: 'pipe', stderr: 'pipe', windowsHide: true });
		const logs = (await new Response(pg.stdout).text()) + (await new Response(pg.stderr).text());

		assert.equal(await pg.exited, 0);

		for (const secret of [
			...canaries,
			values.pgPassword,
			values.migrationPassword,
			values.runtimePassword,
			values.controlToken,
			...Object.values(values.keyring.keys),
		])
			if (secret) assert.ok(!(publicText + logs).includes(secret), 'secret canary leaked');
	});

	const directory = join(root, '.local/results', manifest.runId);

	await mkdir(directory, { recursive: true });

	const result = { stage: 'P03', runId: manifest.runId, checkedAt: new Date().toISOString(), status: 'PASS', evidence };

	await writeFile(join(directory, 'P03-live.json'), JSON.stringify(result, null, 2) + '\n');

	return result;
}

if (import.meta.main) {
	try {
		await securityLive(await readManifest());
	} catch (error) {
		console.error(error instanceof Error ? error.message : 'security_failed');
		process.exitCode = 1;
	}
}
