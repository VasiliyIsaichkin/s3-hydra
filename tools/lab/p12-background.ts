import assert from 'node:assert/strict';

import { type GeoFixture, geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { policy } from './p12-conflicts';
import { partition } from './p12-foreground';
import { rawObject } from './p12-native';
import { control } from './resources';
import { waitFor } from './system';

export async function autonomousBackground(client: AutonomousClient, f: GeoFixture) {
	await policy(client, f, { versioningMode: 'disabled', partitionBackground: 'defer' });

	const key = 'p12-authority-' + crypto.randomUUID(),
		unknown = 'p12-unknown-' + crypto.randomUUID();
	const r = await client.s3(0, f.pair, f.name, key, 'PUT', 'known bytes');

	assert.equal(r.status, 200);
	await r.arrayBuffer();
	await client.replicated(f.bucket, key);

	const hex = Buffer.from(key).toString('hex'),
		unknownHex = Buffer.from(unknown).toString('hex');
	const before = await geoSql(client.m, 0, `SELECT count(*) FROM object_revision WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex')`);
	const binding = `/buckets/${f.bucket}/sources/${f.sources[0]}`;
	const background = async (mode: string) => {
		const old = await client.api(0, `/buckets/${f.bucket}/policy`);

		assert.equal((await client.api(0, `/buckets/${f.bucket}/policy`, 'PATCH', { partitionBackground: mode }, old.value.revision)).status, 202);
	};
	const reconcile = async () => {
		const old = await client.api(0, binding);

		assert.equal((await client.api(0, binding + '/reconcile', 'POST', {}, old.value.revision)).status, 202);
	};

	await partition(client, false);

	try {
		await waitFor(
			async () => (await geoSql(client.m, 0, `SELECT hydra.hydra_background_allowed('${f.bucket}')`)) === 'f',
			'defer waits during WAN loss',
			30000,
		);

		for (const [name, body] of [
			[key, 'external damage'],
			[unknown, 'unknown untouched'],
		]) {
			const raw = await rawObject(client, 0, name, 'PUT', body);

			assert.equal(raw.status, 200);
			await raw.arrayBuffer();
		}

		const counters = (await control(client.m, 'stats', { route: 'A' })) as { operations: Record<string, number> };

		await reconcile();

		const after = (await control(client.m, 'stats', { route: 'A' })) as { operations: Record<string, number> };

		assert.equal(after.operations.list, counters.operations.list, 'defer does not start full traversal');
		await background('local_primary');

		await waitFor(
			async () => {
				const raw = await rawObject(client, 0, key);

				return raw.status === 200 && (await raw.text()) === 'known bytes';
			},
			'local_primary restores known bytes without WAN',
			60000,
		);

		assert.equal(
			await geoSql(client.m, 0, `SELECT count(*) FROM object_revision WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex')`),
			before,
			'own repair is not external PUT',
		);

		assert.equal(
			await geoSql(client.m, 0, `SELECT count(*) FROM object_head WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${unknownHex}','hex')`),
			'0',
		);

		const untouched = await rawObject(client, 0, unknown);

		assert.equal(untouched.status, 200);
		assert.equal(await untouched.text(), 'unknown untouched');
		await background('defer');
		assert.equal(await geoSql(client.m, 0, `SELECT hydra.hydra_background_allowed('${f.bucket}')`), 'f');
	} finally {
		await partition(client, true);
	}

	await client.bothCaughtUp();

	return ['T12-BACKGROUND:defer', 'T12-BACKGROUND:local-primary', 'T12-BACKGROUND:mode-switch', 'T12-BACKGROUND:owned-observation'];
}
