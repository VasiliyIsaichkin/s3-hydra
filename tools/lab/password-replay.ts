import assert from 'node:assert/strict';
import { readFile, mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { databaseEnvironment } from './database';
import { binaries, root } from './model';
import { readManifest } from './system';

// Scoped regression: fresh account, native HTTPS, shared PostgreSQL sessions.
async function main() {
	const manifest = await readManifest();
	const origin = `https://localhost:${manifest.ports.managementLb}`;
	const ca = await readFile(join(manifest.directory, 'private/ca.crt'), 'utf8');
	const password = 'synthetic-round1-bootstrap-password';
	const child = Bun.spawn([binaries.hydra, 'bootstrap-admin', '--config', join(manifest.directory, 'hydra-0.json')], {
		env         : { ...process.env, ...(await databaseEnvironment(manifest)), HYDRA_LAB_LOGIN: 'round1-admin', HYDRA_LAB_PASSWORD: password },
		stdout      : 'pipe',
		stderr      : 'pipe',
		windowsHide : true,
	});
	const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

	assert.equal(code, 0, 'bootstrap failed');
	assert.ok(!(out + err).includes(password));
	type Session = { cookie: string; csrf: string };
	type Data = Record<string, unknown>;

	const call = async (method: string, path: string, body?: Data, session?: Session, extra: Record<string, string> = {}) => {
		const response = await fetch(origin + '/api/v1' + path, {
			method,
			headers: {
				origin,
				'content-type'    : 'application/json',
				'idempotency-key' : crypto.randomUUID(),
				...(session ? { cookie: session.cookie, 'x-csrf-token': session.csrf } : {}),
				...extra,
			},
			body   : body ? JSON.stringify(body) : undefined,
			tls    : { ca, rejectUnauthorized: true },
			signal : AbortSignal.timeout(10000),
		});

		assert.equal(response.headers.get('cache-control'), 'no-store');

		const text = await response.text();

		return { status: response.status, data: text ? (JSON.parse(text) as Data) : {}, cookie: response.headers.get('set-cookie')?.split(';')[0] ?? '' };
	};
	const login = async (name: string, secret: string) => {
		const r = await call('POST', '/auth/login', { login: name, password: secret });

		assert.equal(r.status, 200);

		return { cookie: r.cookie, csrf: String(r.data.csrfToken) };
	};
	const admin = await login('round1-admin', password);
	const name = crypto.randomUUID();
	const oldPassword = 'synthetic-round1-old-password';
	const newPassword = 'synthetic-round1-new-password';
	const created = await call('POST', '/users', { login: name, displayName: 'Replay', role: 'full_access', password: oldPassword }, admin);

	assert.equal(created.status, 201);

	const current = await login(name, oldPassword);
	const headers = { 'if-match': `"${created.data.revision}"`, 'idempotency-key': crypto.randomUUID() };
	const body = { oldPassword, newPassword };

	assert.equal((await call('POST', '/auth/password', body, current, headers)).status, 204);
	// Discard the successful reply: reconnect with the newly committed credential.
	assert.equal((await call('GET', '/auth/session', undefined, current)).status, 401);

	const fresh = await login(name, newPassword);

	assert.equal((await call('POST', '/auth/password', body, fresh, headers)).status, 204, 'completed replay must precede old-password verification');
	assert.equal((await call('GET', '/auth/session', undefined, fresh)).status, 200, 'replay must not invalidate the fresh session');
	assert.equal((await call('POST', '/auth/password', { oldPassword, newPassword: newPassword + 'changed' }, fresh, headers)).status, 409);

	const session = await call('GET', '/auth/session', undefined, fresh);
	const revision = (session.data.user as Data).revision;

	assert.equal((await call('POST', '/auth/password', body, fresh, { 'if-match': `"${revision}"` })).status, 401, 'new command still checks old password');

	const directory = join(root, '.local/results', manifest.runId);

	await mkdir(directory, { recursive: true });

	await writeFile(
		join(directory, 'P03-round1-password-replay.json'),
		JSON.stringify(
			{
				runId       : manifest.runId,
				status      : 'PASS',
				checks      : ['lost-reply-fresh-login-replay-204', 'fresh-session-survives-replay', 'changed-body-409', 'new-command-wrong-old-401'],
				tlsVerified : true,
			},
			null,
			2,
		) + '\n',
	);

	console.log('PASS own-password lost-reply replay; fresh session; conflict; wrong old password');
}

if (import.meta.main)
	main().catch((error) => {
		console.error(error instanceof Error ? error.message : 'password_replay_failed');
		process.exitCode = 1;
	});
