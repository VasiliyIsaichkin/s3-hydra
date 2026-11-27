import assert from 'node:assert/strict';

import { type GeoFixture, geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { policy } from './p12-conflicts';

export async function autonomousHints(client: AutonomousClient, f: GeoFixture) {
	for (const enabled of [false, true]) {
		await policy(client, f, { versioningMode: enabled ? 'enabled' : 'disabled' });

		const key = 'p12-known-hint-' + crypto.randomUUID(),
			hex = Buffer.from(key).toString('hex'),
			operation = crypto.randomUUID();

		await geoSql(
			client.m,
			0,
			`INSERT INTO peer_inflight(producer_site,operation_id,bucket_id,key_bytes,generation,expires_at) VALUES('${client.m.geo!.sites[1].id}','${operation}','${f.bucket}',decode('${hex}','hex'),1,clock_timestamp()+interval '15 seconds')`,
		);

		const r = await client.s3(0, f.pair, f.name, key, 'PUT', 'known competitor test');

		assert.equal(r.status, enabled ? 200 : 409, 'known hint blocks unversioned, not independent versioned writes');
		await r.arrayBuffer();

		if (!enabled) {
			assert.equal(await geoSql(client.m, 0, `SELECT count(*) FROM operation WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex')`), '0');

			await geoSql(client.m, 0, `UPDATE peer_inflight SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id='${operation}'`);

			const retry = await client.s3(0, f.pair, f.name, key, 'PUT', 'after hint expiry');

			assert.equal(retry.status, 200);
			await retry.arrayBuffer();
		}

		await geoSql(client.m, 0, `DELETE FROM peer_inflight WHERE operation_id='${operation}'`);
		await client.bothCaughtUp();
	}

	return ['T12-FOREGROUND:known-conflict'];
}
