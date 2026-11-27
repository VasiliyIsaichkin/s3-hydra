import assert from 'node:assert/strict';

import { waitDataIngress } from './ingress-ready';
import { PeerClient, geoSql, type GeoFixture } from './p11-client';
import { peerPgBarrier } from './p11-pg-barrier';
import { control } from './resources';
import { waitFor } from './system';

async function ready(client: PeerClient, index: number) {
	await waitFor(
		async () => {
			try {
				return (await fetch(`http://127.0.0.1:${client.m.ports.hydra[index].operations}/readyz`, { signal: AbortSignal.timeout(1500) })).ok;
			} catch {
				return false;
			}
		},
		`peer process ${index}`,
		60000,
	);

	// Operations readiness does not mean that the LB has accepted its two
	// successful health probes. Verify routing before the first object GET.
	await waitDataIngress(client.m, index < 2 ? 0 : 1, [index]);
}

export async function peerFailures(client: PeerClient, f: GeoFixture, autonomous = false): Promise<string[]> {
	const m = client.m,
		cases: string[] = [];

	let number = 0;

	const put = async (label: string) => {
		const key = `p11-failure-${label}-${crypto.randomUUID()}`,
			body = `durable bytes ${++number}`;
		const r = await client.s3(0, f.pair, f.name, key, 'PUT', body);

		assert.equal(r.status, 200, label + ' primary ACK');
		await r.arrayBuffer();

		return { key, body };
	};
	const read = async ({ key, body }: { key: string; body: string }) => {
		const r = await client.s3(1, f.pair, f.name, key);

		assert.equal(r.status, 200, 'standby confirmed GET');
		assert.equal(await r.text(), body, 'standby exact bytes');
	};

	await client.caughtUp();
	await control(m, 'stop', { index: 1 });

	let release = await peerPgBarrier(m, 0, 'publication');

	try {
		const object = await put('before-publication');

		assert(BigInt(await geoSql(m, 0, 'SELECT count(*) FROM outbox_event WHERE publication_seq IS NULL')) > 0n);
		await control(m, 'stop', { index: 0, hard: true });
		await release();
		await control(m, 'restart', { index: 1 });
		await ready(client, 1);
		await client.caughtUp();
		await read(object);
		cases.push('T11-JOURNAL:no-wan-ack', 'T11-FAILURE:publisher-kill');
	} finally {
		await release();
		await control(m, 'restart', { index: 0 });
		await ready(client, 0);
	}

	await control(m, 'stop', { index: 3 }); // Only process2 can receive the next object.
	release = await peerPgBarrier(m, 1, 'apply');

	try {
		const object = await put('received');

		await waitFor(
			async () =>
				(await geoSql(
					m,
					1,
					`SELECT EXISTS(SELECT 1 FROM inbox_event WHERE record_kind='object_commit' AND state<>'applied' AND position(decode('${Buffer.from(object.key).toString('hex')}','hex') in payload_bytes)>0)`,
				)) === 't',
			'durable received before apply',
			60000,
		);

		await control(m, 'stop', { index: 2, hard: true });
		await release();
		await control(m, 'restart', { index: 3 });
		await ready(client, 3);
		await client.caughtUp();
		await read(object);
		cases.push('T11-FAILURE:receiver-kill');
	} finally {
		await release();
		await control(m, 'restart', { index: 2 });
		await ready(client, 2);
		await control(m, 'restart', { index: 3 });
		await ready(client, 3);
	}

	await control(m, 'stop', { index: 3 });
	release = await peerPgBarrier(m, 1, 'management');

	try {
		const login = 'p11-apply-' + crypto.randomUUID();
		const user = await client.api(0, '/users', 'POST', {
			login,
			displayName : 'Apply crash',
			role        : 'read_only',
			enabled     : true,
			password    : 'P11-' + crypto.randomUUID(),
		});

		assert.equal(user.status, 201, 'primary config ACK');

		await waitFor(
			async () => (await geoSql(m, 1, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='advisory' AND usename='hydra_runtime')")) === 't',
			'apply transaction barrier',
			60000,
		);

		assert.equal(await geoSql(m, 1, `SELECT count(*) FROM ui_user WHERE id='${user.value.id}'`), '0', 'uncommitted apply is invisible');
		await control(m, 'stop', { index: 2, hard: true });
		await release();
		await control(m, 'restart', { index: 3 });
		await ready(client, 3);
		await client.caughtUp();
		assert.equal(await geoSql(m, 1, `SELECT count(*) FROM ui_user WHERE id='${user.value.id}'`), '1', 'atomic replay after apply process kill');
		cases.push('T11-FAILURE:apply-kill');
	} finally {
		await release();
		await control(m, 'restart', { index: 2 });
		await ready(client, 2);
	}

	await control(m, 'geo-route', { site: 0, index: 0, enabled: false });
	await control(m, 'geo-route', { site: 1, index: 2, enabled: false });

	let offline: { key: string; body: string };

	try {
		offline = await put('wan');
	} finally {
		await control(m, 'geo-route', { site: 0, index: 0, enabled: true });
		await control(m, 'geo-route', { site: 1, index: 2, enabled: true });
	}

	await client.caughtUp();
	await read(offline!);
	cases.push('T11-FAILURE:wan');

	await control(m, 'geo-pg', { site: 1, enabled: false });

	let pgOffline: { key: string; body: string };

	try {
		pgOffline = await put('secondary-pg');
	} finally {
		await control(m, 'geo-pg', { site: 1, enabled: true });
	}

	await ready(client, 2);
	await ready(client, 3);
	await client.caughtUp();
	await read(pgOffline!);
	cases.push('T11-FAILURE:secondary-pg');
	await client.replicated(f.bucket, pgOffline!.key);
	await control(m, 'stop', { index: 0, hard: true });
	await control(m, 'stop', { index: 1, hard: true });

	try {
		await read(pgOffline!);

		const write = await client.s3(1, f.pair, f.name, 'p12-primary-loss-' + crypto.randomUUID(), 'PUT', 'autonomous write after process loss');

		assert.equal(write.status, autonomous ? 200 : 503, autonomous ? 'ready site writes without implicit promotion' : 'no implicit promotion');
		await write.arrayBuffer();
		cases.push('T11-FAILURE:primary-loss-read');
	} finally {
		for (const index of [0, 1]) {
			await control(m, 'restart', { index });
			await ready(client, index);
		}
	}

	if (!autonomous) assert.equal(await geoSql(m, 1, 'SELECT count(*) FROM mutation_attempt'), '0', 'standby never dispatched a native mutation');
	assert.equal(await geoSql(m, 1, 'SELECT count(*) FROM probe_run'), '0', 'standby never ran probes');

	assert.equal(await geoSql(m, 1, "SELECT count(*) FROM peer_state WHERE mode='manual_rejoin_required'"), '0', 'ordinary faults do not persist manual gates');

	if (!autonomous) cases.push('T11-STANDBY:workers-paused');

	return cases;
}
