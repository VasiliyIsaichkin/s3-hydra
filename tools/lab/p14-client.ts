import assert from 'node:assert/strict';

import { PeerClient } from './p11-client';
import { assertSecretOutputAbsent } from './secret-output';
import type { components } from '../../ui/generated/management';

export type Dto = components['schemas'];
export type Session = { cookie: string; csrf: string };
export type SiteIndex = 0 | 1;
export type Options = {
	method?      : 'GET' | 'POST' | 'PATCH' | 'DELETE';
	session?     : Session;
	json?        : unknown;
	rawBody?     : string;
	revision?    : string;
	idempotency? : string | null;
	origin?      : string | null;
	headers?     : Record<string, string>;
	signal?      : AbortSignal;
};

export type Reply<T> = { status: number; value: T; headers: Headers };

const apiPrefix = '/api/v1';

export function ensure(value: unknown, scenario: string): asserts value {
	if (!value) throw new Error('P14_HTTP:' + scenario);
}

export class P14Client {
	constructor(readonly geo: PeerClient) {}

	origin(site: SiteIndex) {
		const { ports } = this.geo.m;

		return `https://localhost:${site === 0 ? ports.managementLb : ports.managementTwoLb}`;
	}

	async fetch(site: SiteIndex, path: string, options: Options = {}) {
		ensure(path.startsWith('/') && !path.startsWith('//'), 'local_management_path');

		const origin = this.origin(site),
			method = options.method ?? 'GET';
		const headers = new Headers(options.headers);
		const session = options.session;
		const suppliedOrigin = options.origin === undefined ? origin : options.origin;

		if (suppliedOrigin !== null) headers.set('origin', suppliedOrigin);
		if (session) {
			headers.set('cookie', session.cookie);

			if (!headers.has('x-csrf-token')) headers.set('x-csrf-token', session.csrf);
		}

		if (options.revision !== undefined) headers.set('if-match', `"${options.revision}"`);
		if (method !== 'GET' && options.idempotency !== null) headers.set('idempotency-key', options.idempotency ?? crypto.randomUUID());

		const body = options.rawBody ?? (options.json === undefined ? undefined : JSON.stringify(options.json));

		if (body !== undefined) headers.set('content-type', 'application/json');
		PeerClient.remember(options.json);

		return fetch(origin + apiPrefix + path, {
			method,
			headers,
			body,
			tls      : { ca: this.geo.ca },
			redirect : 'manual',
			signal   : options.signal ?? AbortSignal.timeout(20000),
		});
	}

	async api<T>(site: SiteIndex, path: string, options?: Options, safe = true): Promise<Reply<T>> {
		const r = await this.fetch(site, path, options);
		const body = await r.text();

		if (safe) assertSecretOutputAbsent(body, [...PeerClient.canaries]);

		let value: T;

		try {
			value = body ? (JSON.parse(body) as T) : (null as T);
		} catch {
			throw new Error('P14_HTTP:invalid_json_response');
		}

		return { status: r.status, value, headers: r.headers };
	}

	async login(site: SiteIndex, login: string, password: string) {
		const r = await this.api<Dto['Session']>(site, '/auth/login', { method: 'POST', json: { login, password } }, false);

		assert.equal(r.status, 200, 'P14 authorized login');

		const header = r.headers.get('set-cookie') ?? '';
		const cookie = header.split(';')[0] ?? '';

		ensure(/^__Host-hydra_session=[A-Za-z0-9_-]{43}$/.test(cookie), 'session_cookie_shape');

		for (const attribute of ['Secure', 'HttpOnly', 'SameSite=Strict', 'Path=/'])
			ensure(
				header.split(';').some((part) => part.trim().toLowerCase() === attribute.toLowerCase()),
				'session_cookie_security',
			);

		ensure(!/;\s*Domain=/i.test(header), 'session_cookie_host_only');
		ensure(typeof r.value.csrfToken === 'string' && r.value.csrfToken.length > 10, 'session_csrf_shape');
		PeerClient.remember(r.value);
		PeerClient.canaries.add(cookie.slice('__Host-hydra_session='.length));

		return { cookie, csrf: r.value.csrfToken } satisfies Session;
	}

	async snapshot(site: SiteIndex, session: Session) {
		const r = await this.api<Dto['Snapshot']>(site, '/snapshot?pageSize=1', { session });

		assert.equal(r.status, 200, 'P14 snapshot');

		return r.value;
	}
}

export async function createUser(client: P14Client, session: Session, role: Dto['Role']) {
	const login = 'p14-' + crypto.randomUUID(),
		password = 'P14-local-' + crypto.randomUUID();
	const r = await client.api<Dto['User']>(0, '/users', { session, method: 'POST', json: { login, password, displayName: 'P14 fixture', role } });

	assert.equal(r.status, 201, 'P14 user create');

	return { user: r.value, login, password };
}
