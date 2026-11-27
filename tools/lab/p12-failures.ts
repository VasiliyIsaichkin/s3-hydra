import assert from 'node:assert/strict';

import { type GeoFixture, geoSql } from './p11-client';
import { peerFailures } from './p11-failures';
import { AutonomousClient } from './p12-client';
import { partition } from './p12-foreground';
import { waitFor } from './system';

export async function autonomousFailures(client: AutonomousClient, f: GeoFixture) {
	const evidence = await peerFailures(client, f, true);

	for (const id of [
		'T11-FAILURE:publisher-kill',
		'T11-FAILURE:receiver-kill',
		'T11-FAILURE:apply-kill',
		'T11-FAILURE:wan',
		'T11-FAILURE:secondary-pg',
		'T11-FAILURE:primary-loss-read',
	])
		assert(evidence.includes(id), id);

	await client.bothCaughtUp();

	return ['T12-RECOVERY:crash-boundaries', 'T12-RECOVERY:replay-acks'];
}

/** Last geo case: P13 is required to clear the deliberately persisted rejoin gate. */
export async function autonomousManualGate(client: AutonomousClient, f: GeoFixture) {
	await client.bothCaughtUp();
	await partition(client, false);

	for (const site of [0, 1] as const) await geoSql(client.m, site, "UPDATE peer_state SET last_seen=clock_timestamp()-interval '15 days'");
	await partition(client, true);

	await waitFor(
		async () => {
			for (const site of [0, 1] as const)
				if ((await geoSql(client.m, site, "SELECT count(*) FROM peer_state WHERE mode='manual_rejoin_required'")) !== '1') return false;

			return true;
		},
		'14d persisted manual gate',
		30000,
	);

	for (const site of [0, 1] as const) {
		const key = 'p12-manual-' + site + '-' + crypto.randomUUID();
		const r = await client.s3(site, f.pair, f.name, key, 'PUT', 'local work under manual gate');

		assert.equal(r.status, 200);
		await r.arrayBuffer();

		const read = await client.s3(site, f.pair, f.name, key);

		assert.equal(read.status, 200);
		assert.equal(await read.text(), 'local work under manual gate');

		const status = await client.api<{ replication: { manualReviewRequired: boolean } }>(site, '/status');

		assert.equal(status.status, 200);
		assert(status.value.replication.manualReviewRequired);
	}

	return ['T12-RECOVERY:manual-gate-local-work'];
}
