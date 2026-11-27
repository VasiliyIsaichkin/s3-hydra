import { join } from 'node:path';

import type { Page, Route } from 'playwright-core';

import { owner, type Manifest } from './model';
import { PeerClient } from './p11-client';
import { browserOrigin, ownedBrowser } from './p15-browser';
import { assertSecretOutputAbsent } from './secret-output';
import type { Dto } from './p14-client';

type RecordCase = (id: string, pass: boolean, details?: unknown) => void;

function check(condition: unknown, label: string): asserts condition {
	if (!condition) throw new Error(label);
}

function register(value: string) {
	PeerClient.canaries.add(value);

	return value;
}

function canaries(includePublicIds = true) {
	return [...PeerClient.canaries].filter((value) => includePublicIds || !/^HYDRA[0-9a-f]{32}$/i.test(value));
}

async function list<T>(page: Page, path: string) {
	const reply = await page.evaluate(async (resource) => {
		const response = await fetch('/api/v1' + resource, { cache: 'no-store', signal: AbortSignal.timeout(10_000) });

		return { status: response.status, text: await response.text() };
	}, path);

	check(reply.status === 200, `access_http_${reply.status}`);
	assertSecretOutputAbsent(reply.text, canaries(!path.startsWith('/keys?')));

	return JSON.parse(reply.text) as T;
}

async function forwardLocalMutation(manifest: Manifest, route: Route) {
	const request = route.request();
	const url = new URL(request.url());

	check(url.origin === browserOrigin(manifest) && url.pathname.startsWith('/api/v1/') && request.method() === 'POST', 'access_forwarder_scope');

	const ca = await Bun.file(join(manifest.directory, 'private/ca.crt')).text();

	return fetch(url, {
		method   : request.method(),
		headers  : await request.allHeaders(),
		body     : request.postData(),
		tls      : { ca },
		signal   : AbortSignal.timeout(10_000),
		redirect : 'error',
	});
}

function row(page: Page, label: string) {
	return page.getByTestId('access-row').filter({ hasText: label });
}

async function tab(page: Page, section: string) {
	await page.goto(new URL(`/access/${section}`, page.url()).href);
	await page.getByTestId('access-page').waitFor();
}

async function submit(page: Page, status?: number) {
	const button = page.getByTestId('access-submit');

	if (status === undefined) return button.click();

	await Promise.all([
		page.waitForResponse((candidate) => candidate.url().includes('/api/v1/') && candidate.request().method() !== 'GET' && candidate.status() === status),
		button.click(),
	]);
}

async function addGrant(page: Page, bucket: string) {
	await page.locator(`#access-grant-bucket option[value="${bucket}"]`).waitFor({ state: 'attached' });
	await page.locator('#access-grant-bucket').selectOption(bucket);
	await page.getByTestId('access-grant-add').click();
	await page.getByLabel('Профиль доступа').selectOption('advanced');
	check(await page.getByLabel('Чтение объекта', { exact: true }).isChecked(), 'access_advanced_preserved_get');
	await page.getByLabel('Запись объекта', { exact: true }).check();
}

async function reveal(page: Page, name: string) {
	await row(page, name).getByTestId('access-reveal').click();
	await page.locator('#access-reason').fill('Локальная проверка процедуры раскрытия');
	await submit(page, 200);
	await page.getByTestId('access-secret-value').waitFor();
}

async function secretShown(page: Page) {
	const value = await page.getByTestId('access-secret-value').textContent();

	check(value, 'access_secret_expected');

	return register(value);
}

async function scanBrowser(page: Page) {
	const visible = await page.evaluate(() =>
		JSON.stringify({
			url     : location.href,
			html    : document.body.innerHTML,
			inputs  : Array.from(document.querySelectorAll<HTMLInputElement>('input')).map((element) => element.value),
			local   : { ...localStorage },
			session : { ...sessionStorage },
		}),
	);

	assertSecretOutputAbsent(visible, canaries(!new URL(page.url()).pathname.endsWith('/keys')));
}

async function users(page: Page, login: string, password: string, replacement: string) {
	await tab(page, 'users');

	const users = await list<Dto['UserPage']>(page, '/users?pageSize=1000');
	const admins = users.items.filter((user) => user.enabled && user.role === 'full_access');

	check(!users.nextCursor && admins.length === 1, 'access_expected_single_fixture_admin');

	const administrator = admins[0]!;

	await page.locator(`[data-resource-id="${administrator.id}"]`).getByTestId('access-edit').click();
	await page.locator('#access-role').selectOption('read_only');
	await submit(page, 409);
	await page.getByTestId('access-error').waitFor();
	check((await page.getByTestId('access-error').textContent())?.includes('LastAdministratorRequired'), 'access_last_administrator');
	await page.getByTestId('access-close').click();

	await page.getByTestId('access-create').click();
	await page.locator('#access-login').fill(login);
	await page.locator('#access-name').fill(login);
	await page.locator('#access-role').selectOption('read_only');
	await page.locator('#access-password').fill(password);
	await submit(page, 201);
	await row(page, login).getByTestId('access-password').click();
	await page.locator('#access-password').fill(replacement);
	await submit(page, 204);
	await page.getByTestId('access-submit').waitFor({ state: 'hidden' });
	await scanBrowser(page);
}

async function newKey(page: Page, name: string, principal: string, bucket: string) {
	await page.getByTestId('access-create').click();
	await page.locator('#access-name').fill(name);
	await page.locator(`#access-principal option[value="${principal}"]`).waitFor({ state: 'attached' });
	await page.locator('#access-principal').selectOption(principal);
	await addGrant(page, bucket);
}

async function keys(page: Page, manifest: Manifest, name: string, replayName: string, principalName: string) {
	const { items: buckets } = await list<Dto['BucketPage']>(page, '/buckets?pageSize=50');
	const bucket = buckets[0]?.id;

	check(bucket, 'access_seeded_bucket_missing');
	await tab(page, 'principals');
	await page.getByTestId('access-create').click();
	await page.locator('#access-name').fill(principalName);
	await addGrant(page, bucket);
	await submit(page, 201);

	const principalRow = row(page, principalName);

	await principalRow.waitFor();

	const principal = await principalRow.getAttribute('data-resource-id');

	check(principal, 'access_created_principal_missing');

	await tab(page, 'keys');
	await newKey(page, name, principal, bucket);
	await submit(page, 201);
	await secretShown(page);
	await page.getByTestId('access-close-secret').click();
	await row(page, name).getByTestId('access-edit').click();
	await page.locator('#access-expiry').fill('2001-01-01T00:00');
	await submit(page, 200);
	await row(page, name).locator('[data-key-state="expired"]').waitFor();
	await row(page, name).getByTestId('access-remove').click();
	await submit(page, 204);
	await row(page, name).locator('[data-key-state="revoked"]').waitFor();
	check(!(await row(page, name).getByTestId('access-reveal').count()), 'access_revoked_reveal_hidden');

	await newKey(page, replayName, principal, bucket);

	const path = new URL('/api/v1/keys', page.url()).href;

	let firstKey: string | undefined,
		firstStatus = 0;

	const loseResponse = async (route: Route) => {
		if (route.request().method() !== 'POST') return route.continue();
		firstKey = route.request().headers()['idempotency-key'];

		const response = await forwardLocalMutation(manifest, route);
		firstStatus = response.status;

		await response.body?.cancel();
		await route.abort('failed');
	};

	await page.route(path, loseResponse);

	try {
		await submit(page);
		await page.getByTestId('access-retry').waitFor();
		check(firstStatus === 201 && firstKey, 'access_create_missing_initial_commit');
	} finally {
		await page.unroute(path, loseResponse);
	}

	const retry = page.waitForResponse((candidate) => candidate.url() === path && candidate.request().method() === 'POST');

	await page.getByTestId('access-retry').click();

	const replay = await retry;

	check(replay.status() === 200 && replay.request().headers()['idempotency-key'] === firstKey, 'access_create_idempotency_replay');
	await page.getByTestId('access-key-replay').waitFor();
	check(!(await page.getByTestId('access-secret').count()), 'access_replay_exposed_key');
	await page.getByTestId('access-key-replay').getByRole('button', { name: 'Закрыть' }).click();
	check((await list<Dto['KeyPage']>(page, '/keys?pageSize=1000')).items.filter((key) => key.name === replayName).length === 1, 'access_replay_duplicate_key');
}

async function credentials(page: Page, name: string) {
	const access = register('p15-key-' + crypto.randomUUID());
	const secret = register('p15-canary-' + crypto.randomUUID());
	const nextAccess = register('p15-key-' + crypto.randomUUID());
	const nextSecret = register('p15-canary-' + crypto.randomUUID());

	await tab(page, 'credentials');
	await page.getByTestId('access-create').click();
	await page.locator('#access-name').fill(name);
	await page.locator('#access-key-id').fill(access);
	await page.locator('#access-key-secret').fill(secret);
	await submit(page, 201);
	await row(page, name).getByTestId('access-rotate').click();
	await page.locator('#access-key-id').fill(nextAccess);
	await page.locator('#access-key-secret').fill(nextSecret);
	await submit(page, 202);

	const operation = page.getByTestId('access-operation-link');

	await operation.waitFor();
	check(/^\/operations\/[0-9a-f-]{36}$/i.test((await operation.getAttribute('href')) ?? ''), 'access_rotation_operation_link');
	await page.getByRole('dialog').getByRole('button', { name: 'Закрыть' }).click();
	await row(page, name).getByText('Желаемое поколение 2', { exact: true }).waitFor();
	await reveal(page, name);
	check((await secretShown(page)) === nextSecret, 'access_rotation_revealed_wrong_generation');
	await page.getByTestId('access-close-secret').click();
	await scanBrowser(page);
	await row(page, name).getByTestId('access-remove').click();
	await submit(page, 204);
	await row(page, name).waitFor({ state: 'hidden' });
}

async function readOnly(manifest: Manifest, login: string, password: string) {
	const origin = browserOrigin(manifest);
	const context = await ownedBrowser(manifest, 'chrome');

	try {
		const reader: Page = await context.newPage();
		const queried = new Set<string>();

		reader.on('request', (request) => {
			const path = new URL(request.url()).pathname;

			if (/^\/api\/v1\/(users|principals|keys|credentials|audit)(?:\/|$)/.test(path)) queried.add(path);
		});

		await reader.goto(origin + '/access/users');
		await reader.locator('#login-name').fill(login);
		await reader.locator('#login-password').fill(password);
		await reader.getByRole('button', { name: 'Войти', exact: true }).click();
		await reader.waitForURL((url) => url.pathname === '/' && url.searchParams.get('access') === 'restricted');

		for (const resource of ['users', 'principals', 'keys', 'credentials', 'audit']) {
			await reader.goto(`${origin}/access/${resource}`);
			await reader.waitForURL((url) => url.pathname === '/' && url.searchParams.get('access') === 'restricted');
			check(!(await reader.getByTestId('access-page').count()), 'access_read_only_private_page');
		}

		check(queried.size === 0, 'access_read_only_browser_requested_private_dto');

		for (const resource of ['users', 'principals', 'keys', 'credentials', 'audit']) {
			const status = await reader.evaluate(async (name) => {
				const response = await fetch('/api/v1/' + name, { cache: 'no-store', signal: AbortSignal.timeout(10_000) });

				return response.status;
			}, resource);

			check(status === 403, 'access_read_only_private_api');
		}

		await reader.setViewportSize({ width: 390, height: 844 });
		check(await reader.evaluate(() => document.documentElement.scrollWidth <= innerWidth), 'access_read_only_reflow');
		await scanBrowser(reader);
	} finally {
		await context.close();
	}
}

async function secretLifecycle(page: Page, manifest: Manifest, name: string) {
	const checkPage = await page.context().newPage();

	try {
		await checkPage.clock.install();
		await checkPage.goto(new URL('/access/keys', page.url()).href);
		await reveal(checkPage, name);
		await secretShown(checkPage);
		await checkPage.clock.fastForward(60_001);
		await checkPage.getByTestId('access-secret').waitFor({ state: 'hidden' });
		await scanBrowser(checkPage);

		await reveal(checkPage, name);

		const erased = await checkPage.evaluate(() => {
			window.dispatchEvent(new PageTransitionEvent('pagehide', { persisted: true }));

			return !document.querySelector('[data-testid="access-secret-value"]')?.textContent;
		});

		check(erased, 'access_pagehide_secret_remained');
		await checkPage.reload();
		await checkPage.getByTestId('access-page').waitFor();
		await scanBrowser(checkPage);

		await tab(page, 'keys');

		const keyId = await row(page, name).getAttribute('data-resource-id');

		check(keyId, 'access_secret_lifecycle_key_missing');

		const path = new URL(`/api/v1/keys/${keyId}/reveal`, page.url()).href;
		const arrived = Promise.withResolvers<number>();
		const release = Promise.withResolvers<void>();

		await checkPage.route(path, async (route) => {
			try {
				const response = await forwardLocalMutation(manifest, route);
				const headers = route.request().headers();
				const body = Buffer.from(await response.arrayBuffer());

				arrived.resolve(headers['x-csrf-token'] && headers['if-match'] && headers['idempotency-key'] ? response.status : 0);
				await release.promise;

				try {
					await route
						.fulfill({ status: response.status, contentType: 'application/json', headers: { 'cache-control': 'no-store' }, body })
						.catch(() => undefined);
				} finally {
					body.fill(0);
				}
			} catch {
				arrived.resolve(0);
			}
		});

		try {
			await row(checkPage, name).getByTestId('access-reveal').click();
			await checkPage.locator('#access-reason').fill('Проверка отзыва в ходе раскрытия');
			await submit(checkPage);
			check((await Promise.race([arrived.promise, Bun.sleep(10_000).then(() => 0)])) === 200, 'access_delayed_reveal_request');
			await row(page, name).getByTestId('access-remove').click();
			await submit(page, 204);
			await checkPage.getByTestId('access-error').waitFor();
			release.resolve();
			await checkPage.getByTestId('access-close').click();
			check(!(await checkPage.getByTestId('access-secret').count()), 'access_delayed_revoked_secret_visible');
		} finally {
			release.resolve();
		}

		await scanBrowser(checkPage);
	} finally {
		await checkPage.close();
	}

	await tab(page, 'audit');

	const audit = await list<Dto['AuditPage']>(page, '/audit?pageSize=1000');

	check(
		audit.items.some((event) => event.action === 'key_reveal') && audit.items.some((event) => event.action === 'credential_reveal'),
		'access_audit_reveal_missing',
	);

	await scanBrowser(page);
}

export async function browserAccess(page: Page, manifest: Manifest, report: RecordCase) {
	const origin = browserOrigin(manifest);

	check(manifest.owner === owner && new URL(page.url()).origin === origin, 'access_browser_outside_owned_lab');

	const suffix = crypto.randomUUID().slice(-8);
	const login = `p15-reader-${suffix}`;
	const initialPassword = register('P15-local-' + crypto.randomUUID());
	const newPassword = register('P15-rotated-' + crypto.randomUUID());
	const key = `P15 key ${suffix}`;
	const replay = `P15 replay ${suffix}`;
	const principal = `P15 principal ${suffix}`;
	const credential = `P15 profile ${suffix}`;
	const scenarios = [
		['users', () => users(page, login, initialPassword, newPassword)],
		['keys', () => keys(page, manifest, key, replay, principal)],
		['credentials', () => credentials(page, credential)],
		['read-only', () => readOnly(manifest, login, newPassword)],
		['secret-lifecycle', () => secretLifecycle(page, manifest, replay)],
	] as const;

	for (const [name, run] of scenarios) {
		try {
			await run();
			report('BROWSER:access-' + name, true);
		} catch (error) {
			const message = error instanceof Error ? error.message.split('\n')[0]!.slice(0, 300) : 'access_browser_unknown_failure';

			report(
				'BROWSER:access-' + name,
				false,
				[...PeerClient.canaries].some((value) => value && message.includes(value)) ? 'access_browser_redacted_error' : message,
			);
		}
	}
}
