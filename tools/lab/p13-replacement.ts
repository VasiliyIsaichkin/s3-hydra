import assert from 'node:assert/strict';
import { copyFile } from 'node:fs/promises';
import { join } from 'node:path';

import { root } from './model';
import { type GeoFixture, geoSql } from './p11-client';
import { AutonomousClient, resumeAutonomous } from './p12-client';
import { processReady } from './p12-foreground';
import { stopRecoveryCoordinator, replacePgVolumes, startRecoveryDatabases, startRecoveryCoordinator, recoveryMetadata } from './p13-pg-fixture';
import { peerCertificate } from './peer-pki';
import { control } from './resources';
import { saveManifest, waitFor } from './system';

/** One discarded database, a fresh site/epoch/certificate and the old S3 data. */
export async function freshIdentityRejoin(client: AutonomousClient, f: GeoFixture) {
	const m = client.m;

	assert.ok(m.geo);

	const retired = m.geo.sites[1]!.id,
		replacement = crypto.randomUUID(),
		donor = m.geo.sites[0]!.id;

	assert.equal(await geoSql(m, 0, 'SELECT site_id::text FROM primary_assignment'), donor, 'promotion is a separate explicit operation');

	const key = 'p13-replacement-' + crypto.randomUUID() + '.jpg',
		bytes = 'photo survives a discarded peer PostgreSQL';
	const put = await client.s3(1, f.pair, f.name, key, 'PUT', bytes);

	assert.equal(put.status, 200);
	await put.arrayBuffer();
	await client.bothCaughtUp();

	const oldEpoch = await geoSql(m, 1, 'SELECT epoch::text FROM publication_state');

	for (const index of [2, 3]) await control(m, 'stop', { index });

	const site = await client.api(0, `/sites/${retired}`);

	assert.equal(site.status, 200);

	const result = await client.api<{ id: string }>(
		0,
		`/sites/${retired}/replacement`,
		'POST',
		{
			replacementSiteId      : replacement,
			name                   : 'replacement-c',
			peerEndpoint           : `https://localhost:${m.ports.peerTwo}`,
			externalFenceConfirmed : true,
			reason                 : 'owned discarded PG acceptance',
		},
		site.value.revision,
	);

	assert.equal(result.status, 202);

	let next = await stopRecoveryCoordinator(m);

	await replacePgVolumes(next, ['site-two-pg']);

	for (const ext of ['crt', 'key']) await copyFile(join(next.directory, `private/peer-1.${ext}`), join(next.directory, `private/retired-b.${ext}`));
	next.geo!.sites[1]!.id = replacement;
	next.geo!.sites[1]!.name = 'site-two';

	await saveManifest(next);
	await peerCertificate(next, 'peer-replacement-c', replacement, next.installationId);

	for (const ext of ['crt', 'key']) await copyFile(join(next.directory, `private/peer-replacement-c.${ext}`), join(next.directory, `private/peer-1.${ext}`));
	await startRecoveryDatabases(next, ['site-two-pg']);
	await recoveryMetadata(next, 2, 'migrate');
	assert.equal(await geoSql(next, 1, 'SELECT count(*) FROM ui_user'), '0');
	assert.notEqual(await geoSql(next, 1, 'SELECT epoch::text FROM publication_state'), oldEpoch);

	await recoveryMetadata(next, 2, 'join-peer', ['--donor-site', donor]);

	const joinId = await geoSql(next, 1, 'SELECT operation_id::text FROM hydra.peer_join_state');
	next = await startRecoveryCoordinator(next);

	await waitFor(
		async () => {
			const phase = await geoSql(next, 1, `SELECT phase FROM hydra.recovery_operation WHERE id='${joinId}'`);

			if (phase === 'failed') throw new Error('replacement_join_failed');
			return phase === 'complete';
		},
		'fresh C snapshot, native walk and final checkpoint',
		240000,
	);

	const resumed = await resumeAutonomous(next);

	for (const index of [2, 3]) await processReady(resumed.client, index);

	const read = await resumed.client.s3(1, f.pair, f.name, key);

	assert.equal(read.status, 200);
	assert.equal(await read.text(), bytes);
	assert.equal(await geoSql(next, 0, `SELECT deleted FROM site WHERE id='${retired}'`), 't');
	assert.equal(await geoSql(next, 1, 'SELECT site_id::text FROM peer_local_state'), replacement);

	await waitFor(
		async () => (await geoSql(next, 0, `SELECT verified_at IS NOT NULL FROM hydra.site_replacement WHERE retired_site='${retired}'`)) === 't',
		'verified replacement checkpoint',
		60000,
	);

	await resumed.client.bothCaughtUp();

	const newKey = 'p13-replacement-write-' + crypto.randomUUID() + '.jpg';
	const written = await resumed.client.s3(1, f.pair, f.name, newKey, 'PUT', 'new site writes after verified join');

	assert.equal(written.status, 200);
	await written.arrayBuffer();
	await resumed.client.bothCaughtUp();

	const propagated = await resumed.client.s3(0, f.pair, f.name, newKey);

	assert.equal(propagated.status, 200);
	assert.equal(await propagated.text(), 'new site writes after verified join');

	await Bun.write(
		join(root, '.local/results', m.runId, 'P13-replacement.json'),
		JSON.stringify(
			{
				retired,
				replacement,
				oldEpoch,
				newEpoch: await geoSql(next, 1, 'SELECT epoch::text FROM publication_state'),
				joinId,
				checkpoint    : true,
				read          : true,
				write         : true,
				volumeHistory : next.volumes.filter((v) => v.role.startsWith('retired-')),
			},
			null,
			2,
		),
	);

	return { client: resumed.client, fixture: f, proofs: ['HTTP:fresh_c_identity_join'] };
}
