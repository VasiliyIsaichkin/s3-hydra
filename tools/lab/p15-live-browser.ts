import assert from 'node:assert/strict';

import { expect } from 'playwright/test';
import type { Page } from 'playwright-core';

import { PeerClient } from './p11-client';
import { browserOrigin, type BrowserReport } from './p15-browser';
import { control } from './resources';
import { waitFor } from './system';
import type { components } from '../../ui/generated/management';

type Schema = components['schemas'];

function eventRequest(url: string) {
	return new URL(url).pathname === '/api/v1/events';
}

async function applyMode(page: Page, value: Schema['ClientAuthMode']) {
	await page.getByTestId('settings-edit').click();
	await page.getByTestId('settings-auth-mode').selectOption(value);
	await page.getByTestId('settings-save').click();
}

export async function browserLive(page: Page, client: PeerClient, report: BrowserReport) {
	const m = client.m;
	const observer = await page.context().newPage();

	try {
		await observer.goto('/settings');
		await expect(observer.getByTestId('settings-mode')).toContainText('Собственные ключи');
		await page.goto('/settings');
		await applyMode(page, 'both');
		await expect(observer.getByTestId('settings-mode')).toContainText('Оба вида ключей');

		const settings = await client.api<Schema['Settings']>(0, '/settings');

		assert.equal(settings.value.clientAuthMode, 'both');
		report('BROWSER:sse-two-tabs', true, { settings: 'both', observerNavigated: false });

		await page.getByTestId('settings-edit').click();
		await page.getByTestId('settings-auth-mode').selectOption('provider_only');

		const concurrent = await client.api<Schema['Settings']>(0, '/settings', 'PATCH', { clientAuthMode: 'own_only' }, settings.value.revision);

		assert.equal(concurrent.status, 200);

		const stale = page.waitForResponse((res) => res.request().method() === 'PATCH' && res.url().endsWith('/api/v1/settings'));

		await page.getByTestId('settings-save').click();
		assert.equal((await stale).status(), 412);
		await expect(page.getByTestId('settings-auth-mode')).toHaveValue('provider_only');
		await page.getByRole('button', { name: 'Загрузить текущие значения' }).click();
		await expect(page.getByText('Текущий режим: Собственные ключи')).toBeVisible();
		await page.getByRole('button', { name: 'Использовать текущую ревизию' }).click();
		await page.getByTestId('settings-save').click();
		await expect(observer.getByTestId('settings-mode')).toContainText('Ключи провайдеров');
		report('BROWSER:settings-cas', true, { status: 412, draftPreserved: true });
		await applyMode(page, 'own_only');
		await expect(observer.getByTestId('settings-mode')).toContainText('Собственные ключи');
	} finally {
		await observer.close();
	}

	const firstResponse = page.waitForResponse((res) => eventRequest(res.url()) && res.status() === 200);

	await page.goto('/settings');

	const upstream = (await firstResponse).headers()['x-hydra-lab-upstream'];
	const index = m.ports.hydra.slice(0, 2).findIndex((node) => upstream?.endsWith('127.0.0.1:' + node.management));

	assert(index >= 0, 'sse_managed_upstream_unknown');
	await expect(page.getByTestId('settings-mode')).toContainText('Собственные ключи');

	const held = Promise.withResolvers<void>();
	const release = Promise.withResolvers<void>();
	const settingsPattern = (url: URL) => url.pathname === '/api/v1/settings';

	let pause = true;

	await page.route(settingsPattern, async (route) => {
		if (!pause || route.request().method() !== 'GET') return route.fallback();
		pause = false;

		held.resolve();
		await release.promise;
		await route.abort().catch(() => undefined);
	});

	let stopped = false;

	try {
		const current = await client.api<Schema['Settings']>(0, '/settings');

		assert.equal((await client.api(0, '/settings', 'PATCH', { clientAuthMode: 'both' }, current.value.revision)).status, 200);

		await Promise.race([
			held.promise,
			Bun.sleep(10_000).then(() => {
				throw new Error('settings_invalidation_did_not_reach_browser');
			}),
		]);

		const resumed = page.waitForResponse((res) => eventRequest(res.url()) && res.status() === 200 && !!res.request().headers()['last-event-id'], {
			timeout: 20_000,
		});

		void resumed.catch(() => undefined);
		await control(m, 'stop', { index, hard: true });
		stopped = true;

		const next = await resumed;

		assert.notEqual(next.headers()['x-hydra-lab-upstream'], upstream);
		await expect(page.getByTestId('stream-state')).toContainText('События подключены');
		await expect(page.getByTestId('settings-mode')).toContainText('Оба вида ключей');

		report('BROWSER:sse-resume', true, {
			hardKill                   : true,
			sameTab                    : true,
			lastEventId                : true,
			survivingUpstream          : true,
			invalidatedRestRequestHeld : true,
			noLaterMutation            : true,
		});
	} finally {
		release.resolve();
		await page.unroute(settingsPattern);

		if (stopped) await control(m, 'restart', { index });
	}
}

export async function browserRetryAfter(page: Page, client: PeerClient) {
	const times: number[] = [];
	const origin = browserOrigin(client.m);

	let injected = false;

	const events = origin + '/api/v1/events';
	const pattern = (url: URL) => url.href === events || url.href.startsWith(events + '?');

	await page.route(pattern, async (route) => {
		times.push(Date.now());

		if (!injected) {
			injected = true;

			await route.fulfill({ status: 429, headers: { 'Retry-After': '1' }, json: { code: 'TooManyRequests', message: 'Ограничение стенда' } });
		} else await route.fallback();
	});

	try {
		await page.goto('/');
		await waitFor(async () => times.length >= 2, 'P15 Retry-After', 10_000);
		assert(times[1]! - times[0]! >= 1_000, 'retry_before_server_deadline');
		await expect(page.getByTestId('stream-state')).toContainText('События подключены');

		return { response: 429, retryAfterSeconds: 1, elapsedMs: times[1]! - times[0]! };
	} finally {
		await page.unroute(pattern);
	}
}

export async function browserPrimary(page: Page, client: PeerClient) {
	const sites = client.m.geo?.sites;

	assert(sites && sites.length === 2);

	for (const site of [sites[1]!, sites[0]!]) {
		await page.goto('/sites/' + site.id);
		await page.getByTestId('site-primary').click();
		await page.getByTestId('site-primary-reason').fill('Проверка назначения на локальном стенде');

		const applied = page.waitForResponse((res) => res.request().method() === 'POST' && res.url().endsWith('/primary'));

		await page.getByTestId('site-submit').click();

		const response = await applied;

		assert.equal(response.status(), 202);

		const operation = (await response.json()) as Schema['Operation'];

		await client.operation(operation.id);

		const status = await client.api<Schema['Status']>(0, '/status');

		assert.equal(status.value.primarySiteId, site.id);
	}

	await client.caughtUp();

	return { assignedTwice: true, originalPrimaryRestored: true };
}
