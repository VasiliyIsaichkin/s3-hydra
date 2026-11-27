import assert from 'node:assert/strict';
import { join } from 'node:path';

import { geoSql, PeerClient, type GeoFixture } from './p11-client';
import { waitFor } from './system';
import type { Manifest } from './model';

export class AutonomousClient extends PeerClient {
	async bothCaughtUp() {
		await waitFor(
			async () => {
				for (const origin of [0, 1] as const) {
					const sent = await geoSql(
						this.m,
						origin,
						"SELECT last_sequence::text||':'||(SELECT count(*) FROM outbox_event WHERE publication_seq IS NULL)::text FROM publication_state",
					);
					const [published, pending] = sent.split(':');

					if (pending !== '0') return false;

					const applied = await geoSql(
						this.m,
						origin === 0 ? 1 : 0,
						`SELECT GREATEST(p.applied_seq,COALESCE(t.applied_through,0))::text FROM peer_state p LEFT JOIN hydra.peer_transport_segment t ON t.generation=current_setting('hydra.projection_generation')::bigint AND t.producer_site=p.remote_site_id AND t.epoch=p.remote_epoch WHERE p.remote_site_id='${this.m.geo!.sites[origin].id}'`,
					);

					if (!applied || BigInt(applied) < BigInt(published!)) return false;
				}

				return true;
			},
			'both peer applied prefixes',
			90000,
		);
	}
}

export async function resumeAutonomous(m: Manifest) {
	const client = new AutonomousClient(m, await Bun.file(join(m.directory, 'private/ca.crt')).text());
	const admin = (await Bun.file(join(m.directory, 'private/p11-admin.json')).json()) as { login: string; password: string };
	const fixture = (await Bun.file(join(m.directory, 'private/p11-client.json')).json()) as GeoFixture;

	PeerClient.remember(fixture);
	await client.login(0, admin.login, admin.password);
	await client.login(1, admin.login, admin.password);

	return { client, fixture };
}

export async function dualWriter(client: AutonomousClient, f: GeoFixture) {
	const key = 'p12-dual-' + crypto.randomUUID() + '.jpg';
	const bytes = new TextEncoder().encode('local P12 autonomous B write ' + client.m.runId);
	const result = await client.s3(1, f.pair, f.name, key, 'PUT', bytes);

	assert.equal(result.status, 200, 'a ready second site accepts a normal PUT');
	await result.arrayBuffer();
	await client.bothCaughtUp();

	const read = await client.s3(0, f.pair, f.name, key);

	assert.equal(read.status, 200);
	assert.deepEqual(new Uint8Array(await read.arrayBuffer()), bytes);

	return ['T12-FOREGROUND:dual-writer'];
}
