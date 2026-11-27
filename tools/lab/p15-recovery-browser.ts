import assert from 'node:assert/strict';
import { join } from 'node:path';

import type { Page, Response } from 'playwright-core';

import { signHeaders } from '../../checks/s3s/sigv4';
import { databaseEnvironment } from './database';
import { secrets } from './fixtures';
import { binaries, type Manifest } from './model';
import { geoSql, PeerClient, type GeoFixture } from './p11-client';
import { AutonomousClient } from './p12-client';
import { element } from './p12-multipart';
import { recoveryMetadata, startRecoveryCoordinator, stopRecoveryCoordinator } from './p13-pg-fixture';
import { changingCalls, configure } from './p13-recovery-configuration';
import { browserOrigin, runBrowserCase, type BrowserReport } from './p15-browser';
import { control } from './resources';
import { command, waitFor } from './system';
import type { components } from '../../ui/generated/management';

type Dto = components['schemas'];

const reason = 'Приёмочная проверка P15 на собственном стенде';
const timeout = 180000;

function resourceId(value: string) {
	assert.match(value, /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i, 'safe fixture resource ID');

	return value;
}

function primaryOrigin(manifest: Manifest) {
	assert(
		manifest.sources.length === 2 && manifest.sources.every((source) => new URL(source.origin).hostname === 'localhost'),
		'scope: owned loopback S3 fixtures',
	);

	assert(Number.isInteger(manifest.ports.managementLb) && manifest.ports.managementLb > 0, 'scope: owned TLS management LB');

	return browserOrigin(manifest);
}

function at(path: string, method: string) {
	return (response: Response) => new URL(response.url()).pathname === '/api/v1' + path && response.request().method() === method;
}

async function read<T>(page: Page, origin: string, path: string): Promise<T> {
	const result = await page.evaluate(
		async (url) => {
			const response = await fetch(url, { cache: 'no-store', credentials: 'same-origin', signal: AbortSignal.timeout(10000) });

			return { status: response.status, data: response.ok ? await response.json() : null };
		},
		origin + '/api/v1' + path,
	);

	assert.equal(result.status, 200, 'read ' + path);

	return result.data as T;
}

async function accepted(page: Page, origin: string, testId: string, path: string, kind: Dto['Operation']['kind'], revision?: string) {
	const [response] = await Promise.all([page.waitForResponse(at(path, 'POST'), { timeout: 20000 }), page.getByTestId(testId).click({ timeout: 15000 })]);

	assert.equal(response.status(), 202, 'server admission for ' + kind);

	const operation = (await response.json()) as Dto['Operation'];

	assert.equal(operation.kind, kind);
	assert.equal(response.headers().location, '/api/v1/operations/' + resourceId(operation.id));

	if (revision) assert.equal(response.request().headers()['if-match'], JSON.stringify(revision), 'CAS bound to reviewed revision');
	assert.match(response.request().headers()['idempotency-key'] ?? '', /^[0-9a-f-]{36}$/i);
	await page.waitForURL(origin + '/operations/' + operation.id, { timeout: 15000 });

	return operation.id;
}

async function operationState(page: Page, origin: string, id: string, expected: 'succeeded' | 'blocked'): Promise<Dto['Operation']> {
	let opinion: Dto['Operation'] | undefined;

	await waitFor(
		async () => {
			opinion = await read<Dto['Operation']>(page, origin, '/operations/' + id);

			return opinion.state === expected || opinion.state === 'failed' || opinion.state === 'partial';
		},
		'P15 операция ' + id + ' ожидает ' + expected,
		timeout,
	);

	assert(opinion && opinion.state === expected, 'operation state: ' + (opinion?.reason ?? opinion?.state ?? 'unknown'));

	return opinion;
}

async function openSnapshot(page: Page, origin: string, id: string, direction: Dto['RecoverySnapshot']['direction']) {
	const path = '/snapshots/' + resourceId(id);
	const [response] = await Promise.all([page.waitForResponse(at(path, 'GET'), { timeout: 15000 }), page.goto(origin + '/recovery' + path)]);

	assert.equal(response.status(), 200);

	const snapshot = (await response.json()) as Dto['RecoverySnapshot'];

	assert.equal(snapshot.direction, direction);
	assert.equal(snapshot.state, 'complete');
	await page.getByText(direction === 'export' ? 'Экспорт' : 'Импорт', { exact: true }).waitFor();
	await page.getByText(id, { exact: true }).waitFor();

	return snapshot;
}

function snapshotId(manifest: Manifest, direction: Dto['RecoverySnapshot']['direction'], operationId: string) {
	return geoSql(
		manifest,
		0,
		"SELECT id::text FROM snapshot_manifest WHERE direction='" + direction + "' AND recovery_operation_id='" + resourceId(operationId) + "'",
	);
}

async function rejoin(page: Page, manifest: Manifest, origin: string, donor: string, choice: Dto['RejoinChoice']) {
	const path = '/sites/' + donor + '/rejoin';
	const options = await read<Dto['RejoinOptions']>(page, origin, path);

	assert(
		options.options.some((row) => row.choice === choice && row.available && row.preservesLocalPending),
		'server admits choice and preserves local pending',
	);

	await page.goto(origin + '/recovery?site=' + donor);
	await page.getByTestId('recovery-rejoin-choice').selectOption(choice);
	await page.getByTestId('recovery-rejoin-reason').fill(reason);

	const operationId = await accepted(
		page,
		origin,
		'recovery-rejoin-submit',
		path,
		choice === 'journal' ? 'rejoin_journal' : 'rejoin_snapshot',
		options.siteRevision,
	);

	await operationState(page, origin, operationId, 'succeeded');

	if (choice === 'journal') return { operationId, siteRevision: options.siteRevision };

	const snapshot = await openSnapshot(page, origin, await snapshotId(manifest, 'import', operationId), 'import');

	return { operationId, snapshotId: snapshot.id, direction: snapshot.direction };
}

async function seedUpload(manifest: Manifest, fixture: GeoFixture) {
	const client = new AutonomousClient(manifest, await Bun.file(join(manifest.directory, 'private/ca.crt')).text());
	const key = 'p15-handoff-' + crypto.randomUUID();
	const created = await client.s3(0, fixture.pair, fixture.name, key, 'POST', undefined, '?uploads');

	assert.equal(created.status, 200, 'owned multipart create');

	const upload = resourceId(element(await created.text(), 'UploadId'));
	const query = '?uploadId=' + encodeURIComponent(upload);
	const part = await client.s3(0, fixture.pair, fixture.name, key, 'PUT', Buffer.alloc(5 * 1048576, 73), query + '&partNumber=1');

	assert.equal(part.status, 200, 'owned multipart part');
	await part.arrayBuffer();
	await client.bothCaughtUp();

	return { client, key, upload, query };
}

async function handoff(page: Page, origin: string, target: string, fixture: GeoFixture, seed: Awaited<ReturnType<typeof seedUpload>>) {
	const { client, upload, key, query } = seed;
	const path = '/uploads/' + upload;
	const before = await read<Dto['MultipartOwnership']>(page, origin, path);

	await page.goto(origin + '/recovery?tab=uploads');
	await page.getByTestId('recovery-upload-id').fill(upload);
	await page.getByTestId('recovery-upload-open').click();
	await page.getByTestId('recovery-handoff-target').selectOption(target);
	await page.getByTestId('recovery-handoff-reason').fill(reason);

	const operation = await accepted(page, origin, 'recovery-handoff-submit', path + '/handoff', 'multipart_handoff', before.revision);

	await waitFor(
		async () => {
			const current = await read<Dto['MultipartOwnership']>(page, origin, path);

			return current.ownerSiteId === target && BigInt(current.ownerEpoch) > BigInt(before.ownerEpoch) && !current.dispatchClosed;
		},
		'P15 новый владелец multipart',
		timeout,
	);

	const listed = await client.s3(1, fixture.pair, fixture.name, key, 'GET', undefined, query);

	assert.equal(listed.status, 200);
	assert.equal(element(await listed.text(), 'PartNumber'), '1');

	const aborted = await client.s3(1, fixture.pair, fixture.name, key, 'DELETE', undefined, query);

	assert.equal(aborted.status, 204, 'abort owned verification upload on the verified new owner');
	await aborted.arrayBuffer();

	return { operationId: operation, uploadId: upload, ownerSiteId: target, verifiedPart: '1', aborted: true };
}

export async function browserRecovery(page: Page, manifest: Manifest, report: BrowserReport, fixture?: GeoFixture) {
	const origin = primaryOrigin(manifest);

	assert(manifest.geo, 'P15 recovery: prepared two-site fixture');

	const donor = resourceId(manifest.geo.sites[1].id);
	const check = runBrowserCase(report);

	await check('snapshot-export', async () => {
		await page.goto(origin + '/recovery?tab=snapshots');
		await page.getByTestId('recovery-snapshot-recipient').selectOption(donor);
		await page.getByTestId('recovery-snapshot-reason').fill(reason);

		const operationId = await accepted(page, origin, 'recovery-snapshot-submit', '/snapshots', 'snapshot_export');

		await operationState(page, origin, operationId, 'succeeded');

		const id = await snapshotId(manifest, 'export', operationId);
		const snapshot = await openSnapshot(page, origin, id, 'export');

		assert.equal(snapshot.recipientSiteId, donor);

		return { operationId, snapshotId: id, direction: snapshot.direction };
	});

	let upload: Awaited<ReturnType<typeof seedUpload>> | undefined;

	await check('compaction', async () => {
		assert(fixture, 'Нужна настроенная пара S3 с реальной multipart-загрузкой для блокировки очистки');
		upload = await seedUpload(manifest, fixture);

		await page.goto(origin + '/recovery?tab=compaction');
		await page.getByText('Блокировки очистки (pins)', { exact: true }).waitFor();
		await page.getByTestId('recovery-compaction-reason').fill(reason);

		const operationId = await accepted(page, origin, 'recovery-compaction-submit', '/recovery/compaction', 'compaction');
		const operation = await operationState(page, origin, operationId, 'blocked');

		const pin = await geoSql(manifest, 0, "SELECT safe_error FROM hydra.recovery_operation WHERE id='" + resourceId(operationId) + "'");

		assert.equal(pin, 'RECOVERY_COMPACTION_PINNED', 'open multipart pins transport cleanup');
		assert(operation.reason, 'public operation explains that a blocker remains');
		assert.equal(operation.progress.completedCount, '0');

		return { operationId, pinned: true, completedCount: operation.progress.completedCount };
	});

	await check('multipart-handoff', async () => {
		assert(fixture && upload, 'Нужна реальная multipart-загрузка с известной частью');

		return handoff(page, origin, donor, fixture, upload);
	});

	await check('rejoin-journal', () => rejoin(page, manifest, origin, donor, 'journal'));
	await check('rejoin-snapshot', () => rejoin(page, manifest, origin, donor, 'snapshot'));
}

/** Call only on a dedicated owned fixture. The retired runtime stays stopped for fixture cleanup or external join. */
export async function browserRecoveryReplacement(page: Page, manifest: Manifest, report: BrowserReport) {
	await runBrowserCase(report)('replacement', async () => {
		const origin = primaryOrigin(manifest);

		assert(manifest.geo && manifest.ports.peerTwo, 'Нужен отдельный двухплощадочный стенд');

		const old = resourceId(manifest.geo.sites[1].id);
		const site = await read<Dto['Site']>(page, origin, '/sites/' + old);

		assert(!site.primary, 'Сначала назначьте другую основную площадку');

		for (const index of [2, 3]) await control(manifest, 'stop', { index });

		await page.goto(origin + '/recovery?tab=replacement&site=' + old);
		await page.getByText(/join-peer --config/).waitFor();

		const replacement = crypto.randomUUID();

		await page.getByTestId('recovery-replacement-id').fill(replacement);
		await page.getByTestId('recovery-replacement-name').fill('P15 replacement');
		await page.getByTestId('recovery-replacement-endpoint').fill('https://localhost:' + manifest.ports.peerTwo);
		await page.getByTestId('recovery-replacement-reason').fill(reason);
		assert(await page.getByTestId('recovery-replacement-submit').isDisabled(), 'operator fencing consent is required');
		await page.getByTestId('recovery-replacement-fence').check();

		const operationId = await accepted(page, origin, 'recovery-replacement-submit', '/sites/' + old + '/replacement', 'replacement', site.revision);
		const registered = await read<Dto['Site']>(page, origin, '/sites/' + replacement);

		assert.equal(registered.mode, 'manual_rejoin_required', 'backend registration awaits external roster and join');

		const retiredStatus = await page.evaluate(async (id) => (await fetch('/api/v1/sites/' + id, { cache: 'no-store' })).status, old);

		assert.equal(retiredStatus, 404);

		return { operationId, registeredSiteId: replacement, retiredSiteId: old, externalJoinPending: true };
	});
}

/** Prepare the caller's fresh standalone geo fixture without discarding any volumes. */
export async function prepareP15Inert(manifest: Manifest) {
	primaryOrigin(manifest);

	assert(
		manifest.profile === 'geo' && manifest.sourceFixture === 'minio' && manifest.runtimeProfile.recoveryStandalone,
		'requires fresh standalone geo MinIO fixture',
	);

	assert.equal(await geoSql(manifest, 0, 'SELECT count(*) FROM ui_user'), '0', 'requires fresh fixture before administrator setup');
	assert.equal(await geoSql(manifest, 0, 'SELECT count(*) FROM hydra.peer_snapshot_frontier'), '0', 'no prior peer snapshots');

	const values = await secrets(manifest);

	assert(values.s3Access && values.s3Secret, 'requires owned fixture S3 credentials');
	PeerClient.remember({ accessKeyId: values.s3Access, secretAccessKey: values.s3Secret });

	const ca = await Bun.file(join(manifest.directory, 'private/ca.crt')).text();
	const key = 'p15-восстановление +' + crypto.randomUUID();

	for (const source of manifest.sources) {
		const url = new URL('/' + source.bucket + '/' + encodeURIComponent(key), source.origin);
		const body = 'Разные байты на источнике ' + source.route;
		const signed = signHeaders({ url, method: 'PUT', accessKey: values.s3Access, secretKey: values.s3Secret, body });
		const result = await fetch(signed.url, {
			method  : 'PUT',
			headers : signed.headers,
			body,
			tls      : { ca },
			signal   : AbortSignal.timeout(10000),
			redirect : 'error',
		});

		assert.equal(result.status, 200, 'seed one divergent key in the owned MinIO buckets');
		await result.arrayBuffer();
	}

	let current = await stopRecoveryCoordinator(manifest);

	await waitFor(
		async () => (await geoSql(current, 0, 'SELECT count(*) FROM hydra.instance_runtime WHERE heartbeat_until > clock_timestamp()')) === '0',
		'P15 confirmed stop before recover-s3',
		25000,
	);

	await recoveryMetadata(current, 0, 'recover-s3');
	current = await startRecoveryCoordinator(current);

	const admin = { login: 'p15-inert-admin', password: 'P15-inert-' + crypto.randomUUID() };

	PeerClient.remember(admin);

	await command([binaries.hydra, 'bootstrap-admin', '--config', join(current.directory, 'migration.json')], {
		env: { ...(await databaseEnvironment(current)), HYDRA_LAB_LOGIN: admin.login, HYDRA_LAB_PASSWORD: admin.password },
	});

	const client = new PeerClient(current, ca);

	await client.login(0, admin.login, admin.password);

	const status = await client.api<Dto['S3ReconstructionStatus']>(0, '/recovery/s3');

	assert.equal(status.status, 200);
	assert(status.value.state === 'inert' && !status.value.nativeWorkEnabled);
	await configure(client);

	return { manifest: current, admin };
}

/** Call with a fresh inert installation and owned S3 copies that diverge with versioning disabled. */
export async function browserRecoveryS3(page: Page, manifest: Manifest, report: BrowserReport) {
	await runBrowserCase(report)('s3-recovery', async () => {
		const origin = primaryOrigin(manifest);
		const status = await read<Dto['S3ReconstructionStatus']>(page, origin, '/recovery/s3');

		assert(status.state === 'inert' && !status.nativeWorkEnabled, 'Требуется свежая изолированная установка после recover-s3');

		const baseline = await changingCalls(manifest);
		const buckets = await read<Dto['BucketPage']>(page, origin, '/buckets?pageSize=65');

		assert(buckets.items.length && buckets.items.length <= 64 && !buckets.nextCursor, 'Требуются бакеты со всеми привязками');
		await page.goto(origin + '/recovery?tab=s3');

		for (const { id } of buckets.items) await page.getByTestId('recovery-s3-policy-' + id).selectOption('manual');
		await page.getByTestId('recovery-s3-preview-reason').fill(reason);

		const previewId = await accepted(page, origin, 'recovery-s3-preview-submit', '/recovery/s3/previews', 's3_preview', status.revision);

		await operationState(page, origin, previewId, 'succeeded');

		const path = '/recovery/s3/previews/' + previewId;
		const before = await read<Dto['S3RecoveryConflictPage']>(page, origin, path + '/conflicts?pageSize=24');
		const pending = before.items.filter(({ selectedCandidateId }) => selectedCandidateId === null);

		assert.equal(pending.length, 1, 'Фикстура содержит одно различие для ручного выбора');

		const conflict = pending[0]!;

		assert(conflict.candidates.length > 1, 'Требуются разные неверсионируемые копии');
		await page.goto(origin + '/recovery/s3/' + previewId);

		const card = page.getByTestId('recovery-s3-conflict').filter({ hasText: conflict.keyDisplay });
		const winner = conflict.candidates[0]!.id;

		await card.getByTestId('recovery-s3-candidate').selectOption(winner);
		await card.getByTestId('recovery-s3-resolution-reason').fill(reason);

		const [resolved] = await Promise.all([
			page.waitForResponse(at(path + '/resolutions', 'POST'), { timeout: 20000 }),
			card.getByTestId('recovery-s3-resolve').click({ timeout: 15000 }),
		]);

		assert.equal(resolved.status(), 200);

		const selection = resolved.request().postDataJSON() as Dto['S3RecoveryResolution'];

		assert.equal(selection.keyBase64, conflict.keyBase64);
		assert.equal(selection.previewRevision, before.revision);
		assert.equal(selection.candidateId, winner);

		const current = (await resolved.json()) as Dto['S3RecoveryPreview'];

		assert.equal(current.state, 'ready');

		const chosen = await read<Dto['S3RecoveryConflictPage']>(page, origin, path + '/conflicts?pageSize=24');

		assert(chosen.items.some((row) => row.keyBase64 === conflict.keyBase64 && row.selectedCandidateId === winner && row.lossConfirmationRequired));
		assert.deepEqual(await changingCalls(manifest), baseline, 'preview and conflict resolution cause no native mutation');

		await page.getByText('Проверил актуальную ревизию', { exact: true }).click();
		await page.getByTestId('recovery-s3-apply-reason').fill(reason);
		assert(await page.getByTestId('recovery-s3-apply').isDisabled(), 'loss consent is required independently from the choice');
		await page.getByTestId('recovery-s3-loss-confirm').check();

		const operationId = await accepted(page, origin, 'recovery-s3-apply', path + '/apply', 's3_apply', current.revision);

		await operationState(page, origin, operationId, 'succeeded');

		const after = await read<Dto['S3ReconstructionStatus']>(page, origin, '/recovery/s3');

		assert(after.state === 'applied' && after.nativeWorkEnabled);

		return { previewId, operationId, exactKeyPreserved: true, consentRequired: true, nativeWorkEnabled: after.nativeWorkEnabled };
	});
}
