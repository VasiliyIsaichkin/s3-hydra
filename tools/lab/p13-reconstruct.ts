import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { join } from 'node:path';

import { signHeaders } from '../../checks/s3s/sigv4';
import { databaseEnvironment } from './database';
import { secrets } from './fixtures';
import { binaries, root } from './model';
import { geoSql, type GeoFixture } from './p11-client';
import { peerPgBarrier } from './p11-pg-barrier';
import { AutonomousClient } from './p12-client';
import { stopRecoveryCoordinator, replacePgVolumes, startRecoveryDatabases, startRecoveryCoordinator, recoveryMetadata } from './p13-pg-fixture';
import { native, configure, changingCalls } from './p13-recovery-configuration';
import { control } from './resources';
import { command, saveManifest, waitFor } from './system';

/** Both actual PG volumes are destroyed; existing S3 volumes are retained. */
export async function allPgLost(client: AutonomousClient, old: GeoFixture) {
	const original = client.m,
		oldInstallation = original.installationId;
	const clusters = await Promise.all(([0, 1] as const).map((site) => geoSql(original, site, 'SELECT system_identifier::text FROM pg_control_system()')));
	const s3Volumes = original.volumes.filter((v) => ['s3a', 's3b'].includes(v.role)).map((v) => v.name);
	const key = 'p13-all-pg-photo-' + crypto.randomUUID() + '.jpg',
		body = 'S3 bytes outlive every PostgreSQL copy';

	await Bun.write(
		join(original.directory, 'private/p13-allpg-oracle.json'),
		JSON.stringify({ key, sha256: createHash('sha256').update(body).digest('hex') }),
	);

	const s = await secrets(original),
		ca = client.ca;

	for (const source of original.sources) {
		const url = new URL('/' + source.bucket + '/' + key, source.origin),
			signed = signHeaders({ url, method: 'PUT', accessKey: s.s3Access!, secretKey: s.s3Secret!, body });
		const r = await fetch(signed.url, { method: 'PUT', headers: signed.headers, body, tls: { ca } });

		assert.equal(r.status, 200);
		await r.arrayBuffer();
	}

	const foreign = 'p13-foreign-mpu-' + crypto.randomUUID();

	await Bun.write(join(original.directory, 'private/p13-foreign-mpu.json'), JSON.stringify({ key: foreign, upload: null, owner: 'test-controller-only' }));

	const create = await native(original, 0, foreign, 'POST', '?uploads');

	assert.equal(create.status, 200);

	const upload = /<UploadId>([^<]+)<\/UploadId>/.exec(await create.text())?.[1];

	assert.ok(upload);
	await Bun.write(join(original.directory, 'private/p13-foreign-mpu.json'), JSON.stringify({ key: foreign, upload, owner: 'test-controller-only' }));

	let m = await stopRecoveryCoordinator(original);

	await replacePgVolumes(m, ['pg', 'site-two-pg']);
	console.log(JSON.stringify({ P13: 'both_owned_PG_volumes_removed', run: m.runId }));
	m.installationId = crypto.randomUUID();
	m.siteId = crypto.randomUUID();
	m.geo!.sites[0]!.id = m.siteId;
	m.geo!.primarySiteId = m.siteId;
	m.geo!.sites[1]!.id = crypto.randomUUID();
	m.runtimeProfile.recoveryStandalone = true;

	await saveManifest(m);

	const values = await secrets(m),
		kek = crypto.randomUUID();

	values.keyring = { version: 1, activeKeyId: kek, keys: { [kek]: Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64') } };

	await Bun.write(join(m.directory, 'private/secrets.json'), JSON.stringify(values));
	await startRecoveryDatabases(m, ['pg', 'site-two-pg']);

	for (const index of [0, 2] as const) await recoveryMetadata(m, index, 'migrate');

	const freshClusters = await Promise.all(([0, 1] as const).map((site) => geoSql(m, site, 'SELECT system_identifier::text FROM pg_control_system()')));

	assert.ok(freshClusters.every((id) => !clusters.includes(id)));

	assert.deepEqual(
		m.volumes.filter((v) => ['s3a', 's3b'].includes(v.role)).map((v) => v.name),
		s3Volumes,
	);

	assert.equal(await geoSql(m, 0, 'SELECT count(*) FROM ui_user'), '0');
	assert.equal(await geoSql(m, 1, 'SELECT count(*) FROM object_revision'), '0');
	await recoveryMetadata(m, 0, 'recover-s3');
	m = await startRecoveryCoordinator(m);

	const admin = { login: 'p13-new-admin', password: 'P13-new-installation-' + crypto.randomUUID() };

	await Bun.write(join(m.directory, 'private/p13-admin.json'), JSON.stringify(admin));

	await command([binaries.hydra, 'bootstrap-admin', '--config', join(m.directory, 'migration.json')], {
		env: { ...(await databaseEnvironment(m)), HYDRA_LAB_LOGIN: admin.login, HYDRA_LAB_PASSWORD: admin.password },
	});

	const fresh = new AutonomousClient(m, ca);

	await fresh.login(0, admin.login, admin.password);

	const baseline = await changingCalls(m),
		f = await configure(fresh);
	const state = await fresh.api<{ revision: string }>(0, '/recovery/s3');

	assert.equal(state.status, 200);

	const preview = await fresh.api<{ id: string }>(
		0,
		'/recovery/s3/previews',
		'POST',
		{ buckets: [{ bucketId: f.bucket, policy: 'source_priority', sourceOrder: f.sources, importHistory: false }], reason: 'owned complete PG loss' },
		state.value.revision,
	);

	assert.equal(preview.status, 202);
	await fresh.operation(preview.value.id);
	console.log(JSON.stringify({ P13: 'readonly_preview_ready', operation: preview.value.id }));

	const p = await fresh.api<{ id: string; revision: string; state: string; unknownMultipart: string }>(0, `/recovery/s3/previews/${preview.value.id}`);

	assert.equal(p.status, 200);
	assert.equal(p.value.state, 'ready');
	assert.ok(BigInt(p.value.unknownMultipart) >= 1n);
	assert.equal(await geoSql(m, 0, 'SELECT count(*) FROM object_revision'), '0');
	assert.deepEqual(await changingCalls(m), baseline, 'preview and inert configuration must cause zero native mutations');

	const release = await peerPgBarrier(m, 0, 'catalog');

	let apply: { status: number; value: { id: string } };

	try {
		apply = await fresh.api<{ id: string }>(
			0,
			`/recovery/s3/previews/${preview.value.id}/apply`,
			'POST',
			{ previewRevision: p.value.revision, confirmUnversionedLoss: true, reason: 'explicit owned recovery choice' },
			p.value.revision,
		);

		assert.equal(apply.status, 202);

		await waitFor(
			async () =>
				(await geoSql(
					m,
					0,
					"SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'INSERT INTO object_revision%')",
				)) === 't',
			'reconstruction reaches the held catalogue barrier',
			90000,
		);

		for (const index of [0, 1]) await control(m, 'stop', { index, hard: true });
	} finally {
		await release();
	}

	for (const index of [0, 1]) await control(m, 'restart', { index });
	await fresh.operation(apply!.value.id);
	console.log(JSON.stringify({ P13: 'apply_resumed_after_hard_kill', operation: apply!.value.id }));

	await waitFor(
		async () => {
			const states = await Promise.all(
				m.ports.hydra.slice(0, 2).map(async (port) => {
					const r = await fetch(`http://127.0.0.1:${port.operations}/readyz`, { signal: AbortSignal.timeout(1000) });

					return r.ok && ((await r.json()) as { s3Ready: boolean }).s3Ready;
				}),
			);

			return states.every(Boolean);
		},
		'both serving instances observe the durable reconstruction state',
		10000,
	);

	let transientUnavailable = 0;

	await waitFor(
		async () => {
			const read = await fresh.s3(0, f.pair, f.name, key);

			if (read.status === 503) {
				await read.arrayBuffer();
				transientUnavailable++;

				return false;
			}

			assert.equal(read.status, 200);

			assert.equal(
				createHash('sha256')
					.update(new Uint8Array(await read.arrayBuffer()))
					.digest('hex'),
				createHash('sha256').update(body).digest('hex'),
			);

			return true;
		},
		'all serving instances observe reconstruction readiness',
		10000,
	);

	const denied = await fresh.s3(0, old.pair, f.name, key);

	assert.equal(denied.status, 403);
	await denied.arrayBuffer();
	assert.equal(await geoSql(m, 0, 'SELECT count(*) FROM ui_user'), '1', 'old users are not reconstructed from S3');

	const foreignList = await native(m, 0, '', 'GET', '?uploads');

	assert.equal(foreignList.status, 200);
	assert.ok((await foreignList.text()).includes(upload));

	const abort = await native(m, 0, foreign, 'DELETE', '?uploadId=' + encodeURIComponent(upload));

	assert.equal(abort.status, 204);
	await abort.arrayBuffer();

	await Bun.write(
		join(root, '.local/results', m.runId, 'P13-all-pg-lost.json'),
		JSON.stringify(
			{
				oldInstallation,
				newInstallation          : m.installationId,
				emptyBefore              : true,
				preview                  : preview.value.id,
				zeroMutationsBeforeApply : true,
				unknownMpuPreserved      : true,
				hardKill                 : true,
				transientUnavailable,
				readSha256     : createHash('sha256').update(body).digest('hex'),
				retiredVolumes : m.volumes.filter((v) => v.role.startsWith('retired-')),
			},
			null,
			2,
		),
	);

	return { client: fresh, proofs: ['HTTP:all_pg_lost', 'HTTP:all_pg_readonly_preview', 'HTTP:all_pg_unknown_mpu', 'HTTP:s3_apply_hard_kill'] };
}
