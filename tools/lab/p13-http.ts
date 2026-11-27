import assert from 'node:assert/strict';

import { type GeoFixture, geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { autonomousManualGate } from './p12-failures';
import { processReady } from './p12-foreground';
import { completeXml, element } from './p12-multipart';
import { control } from './resources';
import { waitFor } from './system';

/** Independent HTTP signer, two real services/PGs and native reconciliation. */
export async function intactSnapshotRejoin(client: AutonomousClient, f: GeoFixture) {
	const donor = client.m.geo!.sites[0].id;
	const alreadyGated = (await geoSql(client.m, 1, "SELECT count(*) FROM peer_state WHERE mode='manual_rejoin_required'")) === '1';

	const key = 'p13-during-rejoin-' + crypto.randomUUID() + '.jpg',
		bytes = new TextEncoder().encode('P13 autonomous overlay photo');
	const multipart = key + '-multipart',
		first = Buffer.alloc(5 * 1048576, 83),
		last = Buffer.alloc(1048576, 29);
	const create = await client.s3(1, f.pair, f.name, multipart, 'POST', undefined, '?uploads', { 'x-amz-meta-recovery': 'overlay' });

	assert.equal(create.status, 200);

	const upload = element(await create.text(), 'UploadId'),
		query = '?uploadId=' + encodeURIComponent(upload);
	const part1 = await client.s3(1, f.pair, f.name, multipart, 'PUT', first, query + '&partNumber=1');

	assert.equal(part1.status, 200);

	const etag1 = part1.headers.get('etag');

	assert(etag1);
	await part1.arrayBuffer();

	if (!alreadyGated) await autonomousManualGate(client, f);

	const site = await client.api<{ revision: string }>(1, `/sites/${donor}`);

	assert.equal(site.status, 200);

	const routes = ['A', 'B'] as const;

	for (const route of routes)
		await control(client.m, 'fault', { route, fault: { kind: 'barrier', barrier: 'p13-switch-' + route, method: 'GET', queryKey: 'versioning' } });

	try {
		const result = await client.api<{ id: string }>(
			1,
			`/sites/${donor}/rejoin`,
			'POST',
			{ choice: 'snapshot', siteRevision: site.value.revision, reason: 'owned intact-PG recovery' },
			site.value.revision,
		);

		assert.equal(result.status, 202, 'explicit snapshot admission');

		const write = await client.s3(1, f.pair, f.name, key, 'PUT', bytes);

		assert.equal(write.status, 200);
		await write.arrayBuffer();

		const part2 = await client.s3(1, f.pair, f.name, multipart, 'PUT', last, query + '&partNumber=2');

		assert.equal(part2.status, 200);

		const etag2 = part2.headers.get('etag');

		assert(etag2);
		await part2.arrayBuffer();

		await waitFor(
			async () => {
				try {
					await Promise.any(routes.map((route) => control(client.m, 'barrier/wait', { route, barrier: 'p13-switch-' + route })));

					return true;
				} catch {
					return false;
				}
			},
			'native versioning barrier after snapshot transfer',
			180000,
		);

		assert.equal(await geoSql(client.m, 1, `SELECT phase FROM hydra.recovery_operation WHERE id='${result.value.id}'`), 'reconcile');

		for (const index of [2, 3]) await control(client.m, 'stop', { index, hard: true });
		for (const route of routes) await control(client.m, 'fault/clear', { route });
		for (const index of [2, 3]) {
			await control(client.m, 'restart', { index });
			await processReady(client, index);
		}

		await waitFor(
			async () => {
				const state = await client.api<{ state: string }>(1, `/operations/${result.value.id}`);

				assert.equal(state.status, 200);

				if (state.value.state === 'failed') throw new Error('P13_intact_rejoin_failed');
				return state.value.state === 'succeeded';
			},
			'P13 snapshot, overlay, S3 reconciliation and final ACK',
			180000,
		);

		for (const site of [0, 1] as const) {
			const read = await client.s3(site, f.pair, f.name, key);

			assert.equal(read.status, 200);
			assert.deepEqual(new Uint8Array(await read.arrayBuffer()), bytes);
		}

		const operation = result.value.id;
		const proof = await geoSql(
			client.m,
			1,
			`SELECT (SELECT count(*) FROM hydra.recovery_binding_scan WHERE operation_id='${operation}' AND state='complete')::text||':'||(progress->>'s3Reconciled') FROM hydra.recovery_operation WHERE id='${operation}'`,
		);

		assert.equal(proof, '2:true', 'both physical bindings actually enumerated');

		assert.equal(
			await geoSql(
				client.m,
				0,
				`SELECT count(*) FROM hydra.snapshot_checkpoint_ack a JOIN hydra.snapshot_grant g ON g.id=a.grant_id WHERE g.operation_id='${operation}' AND a.completed AND a.s3_reconciled AND a.recipient_epoch IS NOT NULL`,
			),
			'1',
		);

		await client.bothCaughtUp();

		const listed = await client.s3(1, f.pair, f.name, multipart, 'GET', undefined, query);

		assert.equal(listed.status, 200);

		const parts = await listed.text();

		assert(parts.includes(etag1.replaceAll('"', '&quot;')) || parts.includes(etag1));
		assert(parts.includes(etag2.replaceAll('"', '&quot;')) || parts.includes(etag2));

		const complete = await client.s3(
			1,
			f.pair,
			f.name,
			multipart,
			'POST',
			new TextEncoder().encode(completeXml([{ etag: etag1 }, { etag: etag2 }])),
			query,
		);

		assert.equal(complete.status, 200);
		assert(!(await complete.text()).includes('<Error>'));

		const read = await client.s3(1, f.pair, f.name, multipart);

		assert.equal(read.status, 200);
		assert.equal(read.headers.get('x-amz-meta-recovery'), 'overlay');
		assert.deepEqual(Buffer.from(await read.arrayBuffer()), Buffer.concat([first, last]));

		for (const name of [key, multipart]) {
			const deleted = await client.s3(1, f.pair, f.name, name, 'DELETE');

			assert.equal(deleted.status, 204);
			await deleted.arrayBuffer();
		}

		return ['HTTP:intact_snapshot_rejoin', 'HTTP:full_source_walk_checkpoint', 'HTTP:rejoin_multipart_overlay', 'HTTP:switch_ack_crash'];
	} finally {
		for (const route of routes) await control(client.m, 'fault/clear', { route });
	}
}
