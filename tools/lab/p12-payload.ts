import assert from 'node:assert/strict';

import { type GeoFixture, geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { policy } from './p12-conflicts';
import { partition, processReady } from './p12-foreground';
import { rawObject } from './p12-native';
import { control } from './resources';
import { waitFor } from './system';

export async function autonomousPayloadLoss(client: AutonomousClient, f: GeoFixture) {
	await policy(client, f, { versioningMode: 'disabled', conflictMode: 'primary_site' });

	const key = 'p12-no-history-' + crypto.randomUUID(),
		hex = Buffer.from(key).toString('hex');

	await partition(client, false);

	try {
		for (const site of [0, 1] as const) {
			const r = await client.s3(site, f.pair, f.name, key, 'PUT', 'different bytes ' + site);

			assert.equal(r.status, 200);
			await r.arrayBuffer();
		}
	} finally {
		await partition(client, true);
	}

	await client.bothCaughtUp();

	for (const site of [0, 1] as const) {
		const read = await client.s3(site, f.pair, f.name, key);

		assert.equal(read.status, 503, 'lost winning bytes cannot be replaced with losing bytes');
		await read.arrayBuffer();
	}

	await waitFor(
		async () => {
			for (const site of [0, 1] as const)
				if (
					(await geoSql(client.m, site, `SELECT state FROM object_head WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex')`)) !==
					'payload_lost'
				)
					return false;

			return true;
		},
		'explicit loss after known-copy verification',
		45000,
	);

	const successor = 'causal successor after loss';
	const put = await client.s3(1, f.pair, f.name, key, 'PUT', successor);

	assert.equal(put.status, 200);
	await put.arrayBuffer();
	await client.bothCaughtUp();

	for (const site of [0, 1] as const) {
		const r = await client.s3(site, f.pair, f.name, key);

		assert.equal(r.status, 200);
		assert.equal(await r.text(), successor);

		const raw = await rawObject(client, site, key);

		assert.equal(raw.status, 200);
		assert.equal(await raw.text(), successor);
	}

	const before = await geoSql(
		client.m,
		1,
		`SELECT head_revision_id::text FROM object_head WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex')`,
	);
	const removed = await client.s3(0, f.pair, f.name, key, 'DELETE');

	assert.equal(removed.status, 204);
	await removed.arrayBuffer();
	await client.bothCaughtUp();

	const absent = await client.s3(1, f.pair, f.name, key);

	assert.equal(absent.status, 404);
	await absent.arrayBuffer();

	const recreated = await client.s3(1, f.pair, f.name, key, 'PUT', 'different bytes 0');

	assert.equal(recreated.status, 200);
	await recreated.arrayBuffer();
	await client.bothCaughtUp();

	assert.notEqual(
		await geoSql(client.m, 1, `SELECT head_revision_id::text FROM object_head WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex')`),
		before,
		'ABA payload equality does not reuse old logical history',
	);

	for (const site of [0, 1] as const) {
		const r = await client.s3(site, f.pair, f.name, key);

		assert.equal(r.status, 200);
		assert.equal(await r.text(), 'different bytes 0');
	}

	return ['T12-NATIVE:payload-lost', 'T12-NATIVE:aba-delete-recreate'];
}

export async function autonomousSurvivingCopy(client: AutonomousClient, f: GeoFixture) {
	await policy(client, f, { versioningMode: 'disabled', conflictMode: 'primary_site' });

	const key = 'p12-one-survivor-' + crypto.randomUUID();

	try {
		// Model an already known SlowDown on B's route to source B. No native
		// request is sent on that branch, so this is a definite unused attempt.
		assert.equal(
			await geoSql(
				client.m,
				1,
				`INSERT INTO source_backpressure(source_id,config_generation,credential_generation,strikes,max_parallel,spacing_ms,retry_at,next_dispatch_at,last_status) SELECT s.id,s.config_generation,c.generation,1,1,0,clock_timestamp()+interval '5 minutes',clock_timestamp()+interval '5 minutes',503 FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id WHERE s.id='${f.sources[1]}' ON CONFLICT(source_id) DO UPDATE SET epoch=source_backpressure.epoch+1,strikes=1,max_parallel=1,last_status=503,retry_at=excluded.retry_at,next_dispatch_at=excluded.next_dispatch_at RETURNING 'held'`,
			),
			'held',
		);

		for (const index of [2, 3]) {
			await control(client.m, 'restart', { index });
			await processReady(client, index);
		}

		await partition(client, false);

		try {
			const a = await client.s3(0, f.pair, f.name, key, 'PUT', 'retained winning bytes');

			assert.equal(a.status, 200);
			await a.arrayBuffer();

			const b = await client.s3(1, f.pair, f.name, key, 'PUT', 'losing bytes');

			assert.equal(b.status, 200);
			await b.arrayBuffer();
		} finally {
			await partition(client, true);
		}

		await client.bothCaughtUp();

		await waitFor(
			async () => {
				for (const source of [0, 1] as const) {
					const r = await rawObject(client, source, key);

					if (r.status !== 200 || (await r.text()) !== 'retained winning bytes') return false;
				}

				return true;
			},
			'repair surviving winning bytes without history',
			60000,
		);
	} finally {
		await geoSql(
			client.m,
			1,
			`UPDATE source_backpressure SET epoch=epoch+1,strikes=0,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp() WHERE source_id='${f.sources[1]}'`,
		);
	}

	await client.bothCaughtUp();

	for (const site of [0, 1] as const) {
		const r = await client.s3(site, f.pair, f.name, key);

		assert.equal(r.status, 200);
		assert.equal(await r.text(), 'retained winning bytes');
	}

	return ['T12-NATIVE:surviving-bytes'];
}
