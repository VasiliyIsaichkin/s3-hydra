import assert from 'node:assert/strict';
import { createHash, X509Certificate } from 'node:crypto';
import { join } from 'node:path';

import AxeBuilder from '@axe-core/playwright';
import { chromium } from 'playwright';
import { expect } from 'playwright/test';
import type { BrowserContext, Page } from 'playwright-core';

import { secrets } from './fixtures';
import { PeerClient, type GeoFixture, type Pair } from './p11-client';
import type { components } from '../../ui/generated/management';
import type { Manifest } from './model';

type Schema = components['schemas'];
export type BrowserReport = (id: string, pass: boolean, details?: unknown) => void;
type Admin = { login: string; password: string };

export function browserOrigin(manifest: Manifest, site: 0 | 1 = 0) {
	return `https://localhost:${site === 0 ? manifest.ports.managementLb : manifest.ports.managementTwoLb}`;
}

export async function ownedBrowser(manifest: Manifest, channel: 'chrome' | 'msedge', site: 0 | 1 = 0): Promise<BrowserContext> {
	const pem = await Bun.file(join(manifest.directory, 'private/source.crt')).text();
	const der = new X509Certificate(pem).publicKey.export({ type: 'spki', format: 'der' });
	const pin = createHash('sha256').update(der).digest('base64');
	const context = await chromium.launchPersistentContext(join(manifest.directory, 'private', channel + '-' + crypto.randomUUID()), {
		channel,
		baseURL        : browserOrigin(manifest, site),
		headless       : true,
		args           : ['--ignore-certificate-errors-spki-list=' + pin, '--disable-background-networking', '--disable-sync'],
		viewport       : { width: 1440, height: 900 },
		serviceWorkers : 'block',
	});

	context.setDefaultTimeout(10_000);

	await context.route('**/*', (route) => {
		const url = route.request().url();

		return url.startsWith(browserOrigin(manifest, site) + '/') ? route.continue() : route.abort();
	});

	return context;
}

export async function browserLogin(page: Page, manifest: Manifest, user?: Admin) {
	const principal = user ?? ((await Bun.file(join(manifest.directory, 'private/p11-admin.json')).json()) as Admin);

	await page.goto('/login');
	await page.getByLabel('Логин').fill(principal.login);
	await page.getByLabel('Пароль').fill(principal.password);
	await page.getByRole('button', { name: 'Войти', exact: true }).click();
	await expect(page.getByRole('heading', { name: 'Обзор', exact: true })).toBeVisible();
	await expect(page.getByTestId('stream-state')).toContainText('События подключены');
}

export function runBrowserCase(report: BrowserReport) {
	return async (id: string, task: () => Promise<unknown>) => {
		try {
			const proof = await task();

			report('BROWSER:' + id, true, proof);
		} catch (error) {
			const raw = error instanceof Error ? error.message : 'unknown';
			const message = [...PeerClient.canaries].some((value) => value && raw.includes(value)) ? 'sensitive_failure_redacted' : raw.slice(0, 600);

			report('BROWSER:' + id, false, { message });
		}
	};
}

export async function themesAndLayout(page: Page, directory: string) {
	const screenshots: string[] = [];
	const errors: string[] = [];
	const outside: string[] = [];
	const origin = new URL(page.url()).origin;

	page.on('pageerror', (error) => errors.push(error.name));

	page.on('request', (request) => {
		if (new URL(request.url()).origin !== origin) outside.push(request.resourceType());
	});

	await page.goto('/');
	await expect(page.getByRole('heading', { name: 'Требует внимания' })).toBeVisible();

	const toggle = page.getByTestId('theme-toggle');
	const screens = [
		{ name: 'buckets', path: '/buckets', heading: 'Бакеты', button: '' },
		{ name: 'source-form', path: '/sources', heading: 'Источники', button: 'source-add' },
		{ name: 'recovery', path: '/recovery?tab=compaction', heading: 'Восстановление', button: '' },
	];
	const fits = async (scope: string) => {
		assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), 'layout_overflow_' + scope);
	};

	for (const mode of ['dark', 'light'] as const) {
		if ((await page.locator('html').getAttribute('data-mode')) !== mode) await toggle.click();
		await page.reload();
		await expect(page.locator('html')).toHaveAttribute('data-mode', mode);
		await expect(page.getByRole('heading', { name: 'Обзор' })).toBeVisible();
		await page.evaluate(() => document.fonts.ready.then(() => undefined));

		for (const [width, height] of [
			[1440, 900],
			[768, 1024],
			[390, 844],
			[320, 800],
		]) {
			await page.setViewportSize({ width: width!, height: height! });

			await fits('overview_' + width);

			if (width === 320) continue;

			const file = `overview-${mode}-${width}.png`;

			await page.screenshot({ path: join(directory, file), animations: 'disabled' });
			screenshots.push(file);
		}

		await page.setViewportSize({ width: 1440, height: 900 });

		const violations = (await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21aa', 'wcag22aa']).analyze()).violations;

		assert.equal(violations.map((row) => row.id).join(','), '', `axe_${mode}`);

		for (const screen of screens) {
			await page.goto(screen.path);
			await expect(page.getByRole('heading', { name: screen.heading, exact: true })).toBeVisible();

			if (screen.button) await page.getByTestId(screen.button).click();
			if (screen.name === 'buckets') {
				await expect(page.getByRole('link', { name: 'Локальный бакет' })).toBeVisible();

				await page.getByRole('link', { name: 'Локальный бакет' }).evaluate((link) => {
					link.textContent += ' ' + 'ДлинноеИмяБезПробелов'.repeat(5);
				});
			}

			for (const [width, height] of [
				[1440, 900],
				[768, 1024],
				[390, 844],
			]) {
				await page.setViewportSize({ width: width!, height: height! });
				await fits(screen.name + '_' + width);

				const file = `${screen.name}-${mode}-${width}.png`;

				await page.screenshot({ path: join(directory, file), animations: 'disabled' });
				screenshots.push(file);
			}

			await page.setViewportSize({ width: 720, height: 450 });

			await page.evaluate(() => {
				document.documentElement.style.fontSize = '200%';
			});

			await fits(screen.name + '_200percent');

			await page.evaluate(() => {
				document.documentElement.style.removeProperty('font-size');
			});

			await page.setViewportSize({ width: 1440, height: 900 });
		}

		await page.goto('/');
	}

	await page.keyboard.press('Tab');
	assert(await page.evaluate(() => document.activeElement !== document.body), 'keyboard_focus_missing');
	assert.equal(errors.length, 0, 'window_page_errors');
	assert.equal(outside.length, 0, 'app_external_requests');
	await toggle.click();

	return { screenshots, axeViolations: 0, pageErrors: 0, externalRequests: 0 };
}

function activeOperation(page: Page) {
	const id = new URL(page.url()).pathname.match(/^\/operations\/([0-9a-f-]{36})$/i)?.[1];

	assert(id, 'operation_location_missing');

	return id;
}

export async function storageFromBrowser(page: Page, client: PeerClient, seed: number, report: BrowserReport): Promise<GeoFixture> {
	const fixture = await secrets(client.m);
	const profiles = await client.api(0, '/credentials', 'POST', {
		name              : 'Профиль стенда',
		keyPair           : { accessKeyId: fixture.s3Access, secretAccessKey: fixture.s3Secret },
		clientPrincipalId : null,
	});

	assert.equal(profiles.status, 201);

	const sourceIds: string[] = [];

	for (const source of client.m.sources) {
		await page.goto('/sources');
		await page.getByTestId('source-add').click();
		await page.getByTestId('source-name').fill(source.route);
		await page.getByTestId('source-endpoint').fill(source.origin);
		await page.getByTestId('source-bucket').fill(source.bucket);
		await page.getByTestId('source-region').fill('us-east-1');
		await page.getByTestId('source-credential').selectOption(profiles.value.id);
		await page.getByTestId('source-submit').click();
		await page.waitForURL('**/operations/*');
		await client.operation(activeOperation(page));

		const list = await client.api<Schema['SourcePage']>(0, '/sources');
		const id = list.value.items.find((item) => item.name === source.route)?.id;

		assert(id, 'created_source_not_found');
		sourceIds.push(id);
	}

	report('BROWSER:connect-sources', true, { sources: sourceIds.length });

	const name = 'p15-local-' + Math.abs(seed);

	await page.goto('/buckets');
	await page.getByTestId('bucket-add').click();
	await page.getByTestId('bucket-name').fill(name);
	await page.getByTestId('bucket-display-name').fill('Локальный бакет');

	const createdBucket = page.waitForResponse((response) => response.request().method() === 'POST' && response.url().endsWith('/api/v1/buckets'));

	await page.getByTestId('bucket-submit').click();

	const bucketResponse = await createdBucket;

	assert.equal(bucketResponse.status(), 201, JSON.stringify({ createBucket: bucketResponse.status(), code: (await bucketResponse.json())?.code }));
	await page.waitForURL('**/buckets/*');

	const bucket = new URL(page.url()).pathname.slice('/buckets/'.length);

	for (const [index, sourceId] of sourceIds.entries()) {
		await page.goto('/buckets/' + bucket);
		await page.getByTestId('binding-add').click();
		await page.getByTestId('binding-source').selectOption(sourceId);
		await page.getByTestId('binding-priority').fill(String(index));
		await page.getByTestId('binding-observe').uncheck();
		await page.getByTestId('binding-submit').click();
		await page.waitForURL('**/operations/*');
		await client.operation(activeOperation(page));
	}

	report('BROWSER:create-bucket-attach', true, { attachments: sourceIds.length });
	await page.goto('/buckets/' + bucket);

	const first = page.getByTestId('binding-row').filter({ hasText: 'Основной S3' });

	await expect(first).toHaveCount(1);

	const reserve = page.getByTestId('binding-row').filter({ hasText: 'Резерв 1' });

	await reserve.getByTestId('binding-edit').click();
	await page.getByTestId('binding-priority').fill('0');
	await page.getByTestId('binding-observe').check();

	const changedBinding = page.waitForResponse(
		(response) => response.request().method() === 'PATCH' && /\/sources\/[^/]+$/.test(new URL(response.url()).pathname),
	);

	await page.getByTestId('binding-submit').click();
	assert.equal((await changedBinding).status(), 200);

	const rows = page.getByTestId('binding-row');

	await expect(rows).toHaveCount(2);
	await expect(rows.filter({ hasText: 'Основной S3' })).toContainText('Включено');
	await expect(rows.filter({ hasText: 'Автоматически' })).toContainText('Выключено');
	report('BROWSER:priority-observer', true, { unaffectedBindings: 1 });

	const bindingPath = '/buckets/' + bucket + '/sources/' + sourceIds[1];
	const opening = await client.api<Schema['SourceBinding']>(0, bindingPath);

	await rows.filter({ hasText: 'Основной S3' }).getByTestId('binding-edit').click();
	await page.getByTestId('binding-interval').fill('12h');
	assert.equal((await client.api(0, bindingPath, 'PATCH', { observeExternal: false }, opening.value.revision)).status, 200);

	const bindingReply = () => page.waitForResponse((response) => response.request().method() === 'PATCH' && response.url().endsWith(bindingPath));
	const staleBinding = bindingReply();

	await page.getByTestId('binding-submit').click();
	assert.equal((await staleBinding).status(), 412);
	await page.getByRole('button', { name: 'Загрузить текущие значения' }).click();
	await page.getByRole('button', { name: 'Использовать текущую ревизию' }).click();

	const rebased = bindingReply();

	await page.getByTestId('binding-submit').click();

	const response = await rebased;

	assert.equal(response.status(), 200);
	assert.deepEqual(response.request().postDataJSON(), { scanInterval: '12h' });

	const currentBinding = await client.api<Schema['SourceBinding']>(0, bindingPath);

	assert.equal(currentBinding.value.observeExternal, false);
	assert.equal(currentBinding.value.scanInterval, '43200s');
	report('BROWSER:binding-cas', true, { status: 412, preservedConcurrentObservation: true });

	await page.goto('/buckets/' + bucket + '?tab=policy');
	await page.getByTestId('policy-edit').click();
	await page.getByTestId('policy-conflict').selectOption('time_order');

	const applied = page.waitForResponse((response) => response.request().method() === 'PATCH' && response.url().endsWith('/policy'));

	await page.getByTestId('policy-save').click();

	const policyResponse = await applied;

	assert([200, 202].includes(policyResponse.status()), 'bucket_policy_http_' + policyResponse.status());

	if (policyResponse.status() === 202) {
		await page.waitForURL('**/operations/*');
		await client.operation(activeOperation(page));
	}

	const policy = await client.api<Schema['BucketPolicy']>(0, '/buckets/' + bucket + '/policy');

	assert.equal(policy.value.desired.conflictMode, 'time_order');
	report('BROWSER:bucket-policy', true, { status: policyResponse.status(), conflictMode: 'time_order' });

	const grants = [{ bucketId: bucket, mode: 'simple', access: 'read_write' }];
	const principal = await client.api(0, '/principals', 'POST', { name: 'P15 appliance', grants });

	assert.equal(principal.status, 201);

	const key = await client.api<{ key: { id: string }; sensitive: Pair }>(0, '/keys', 'POST', {
		name        : 'P15 appliance',
		principalId : principal.value.id,
		grants,
	});

	assert.equal(key.status, 201);

	PeerClient.canaries.add(key.value.sensitive.secretAccessKey);
	await client.caughtUp();

	return { name, bucket, principal: principal.value.id, keyId: key.value.key.id, pair: key.value.sensitive, sources: sourceIds };
}
