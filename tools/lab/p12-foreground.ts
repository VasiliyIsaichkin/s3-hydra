import assert from 'node:assert/strict';

import { waitDataIngress } from './ingress-ready';
import { type Entity, type GeoFixture, geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { control } from './resources';
import { waitFor } from './system';

export async function partition(client: AutonomousClient, connected: boolean) {
	for (const site of [0, 1] as const) await control(client.m, 'geo-route', { site, index: site * 2, enabled: connected });
}

export async function processReady(client: AutonomousClient, index: number) {
	await waitFor(
		async () => {
			try {
				return (await fetch(`http://127.0.0.1:${client.m.ports.hydra[index].operations}/readyz`, { signal: AbortSignal.timeout(1000) })).ok;
			} catch {
				return false;
			}
		},
		`P12 process ${index}`,
		60000,
	);

	await waitDataIngress(client.m, index < 2 ? 0 : 1, [index]);
}

export async function selectPrimary(client: AutonomousClient, author: 0 | 1, target: 0 | 1) {
	const id = client.m.geo!.sites[target].id;
	const old = await client.api(author, `/sites/${id}`);

	assert.equal(old.status, 200);

	const result = await client.api(author, `/sites/${id}/primary`, 'POST', { reason: 'Локальная проверка P12' }, old.value.revision);

	assert.equal(result.status, 202, 'explicit primary assignment');
	await client.bothCaughtUp();

	for (const site of [0, 1] as const) {
		const r = await client.api<Entity & { primary: boolean }>(site, `/sites/${id}`);

		assert.equal(r.value.primary, true, 'assignment applied at both sites');
	}
}

export async function autonomousForeground(client: AutonomousClient, f: GeoFixture) {
	const cases: string[] = [];

	await client.bothCaughtUp();
	await partition(client, false);

	const written = [0, 1].map((site) => ({ site: site as 0 | 1, key: `p12-offline-${site}-${crypto.randomUUID()}`, body: `autonomous ${site}` }));

	try {
		await Promise.all(
			written.map(async ({ site, key, body }) => {
				const r = await client.s3(site, f.pair, f.name, key, 'PUT', body);

				assert.equal(r.status, 200, 'no WAN grant on local ACK');
				await r.arrayBuffer();

				const read = await client.s3(site, f.pair, f.name, key);

				assert.equal(read.status, 200);
				assert.equal(await read.text(), body);
			}),
		);

		const primary = await client.api<Entity & { primary: boolean }>(1, `/sites/${client.m.geo!.sites[0].id}`);

		assert.equal(primary.value.primary, true, 'WAN failure never promotes a site');
	} finally {
		await partition(client, true);
	}

	await client.bothCaughtUp();

	for (const { site, key, body } of written) {
		const r = await client.s3(site === 0 ? 1 : 0, f.pair, f.name, key);

		assert.equal(r.status, 200);
		assert.equal(await r.text(), body);
	}

	cases.push('T12-FOREGROUND:wan-pg-independent', 'T12-PRIMARY:no-auto-promotion');
	await control(client.m, 'geo-pg', { site: 0, enabled: false });

	const key = 'p12-remote-pg-' + crypto.randomUUID();

	try {
		const r = await client.s3(1, f.pair, f.name, key, 'PUT', 'remote PG is offline');

		assert.equal(r.status, 200);
		await r.arrayBuffer();
	} finally {
		await control(client.m, 'geo-pg', { site: 0, enabled: true });
	}

	for (const index of [0, 1]) await processReady(client, index);
	await client.bothCaughtUp();
	await selectPrimary(client, 1, 1);

	for (const index of [2, 3]) {
		await control(client.m, 'stop', { index, hard: true });
		await control(client.m, 'restart', { index });
		await processReady(client, index);
	}

	assert.equal(
		(await client.api<Entity & { primary: boolean }>(1, `/sites/${client.m.geo!.sites[1].id}`)).value.primary,
		true,
		'bootstrap config cannot undo promotion after restart',
	);

	await selectPrimary(client, 1, 0);
	cases.push('T12-UPGRADE:bootstrap-restart', 'T12-RECOVERY:site-loss-return');

	return cases;
}

type Counters = { operations: Record<string, number> };

export async function autonomousReads(client: AutonomousClient, f: GeoFixture) {
	const key = 'p12-photo-' + crypto.randomUUID() + '/image.jpg',
		body = 'photograph independent read oracle';
	const put = await client.s3(1, f.pair, f.name, key, 'PUT', body, '', { 'content-type': 'image/jpeg' });

	assert.equal(put.status, 200);
	await put.arrayBuffer();
	await client.bothCaughtUp();
	await client.replicated(f.bucket, key);

	const stats = (route: string) => control(client.m, 'stats', { route }) as Promise<Counters>;
	const [a, b] = await Promise.all([stats('A'), stats('B')]);
	const read = await client.s3(1, f.pair, f.name, key);

	assert.equal(read.status, 200);
	assert.equal(await read.text(), body);

	const etag = read.headers.get('etag');

	assert(etag);

	const [aa, bb] = await Promise.all([stats('A'), stats('B')]);

	assert.equal(aa.operations.get - a.operations.get, 1);
	assert.equal(bb.operations.get - b.operations.get, 0);
	assert.equal(aa.operations.list - a.operations.list, 0);
	assert.equal(bb.operations.list - b.operations.list, 0);
	assert.equal((await client.s3(1, f.pair, f.name, key, 'GET', undefined, '', { 'if-none-match': etag })).status, 304);
	assert.equal((await client.s3(1, f.pair, f.name, key, 'GET', undefined, '', { 'if-match': '"wrong"' })).status, 412);

	const range = await client.s3(1, f.pair, f.name, key, 'GET', undefined, '', { range: 'bytes=1-9' });

	assert.equal(range.status, 206);
	assert.equal(await range.text(), body.slice(1, 10));

	const barrier = 'p12-fallback-' + crypto.randomUUID();

	await waitFor(
		async () =>
			(await geoSql(
				client.m,
				1,
				`SELECT NOT EXISTS(SELECT 1 FROM source_backpressure WHERE source_id='${f.sources[0]}' AND retry_at>clock_timestamp())`,
			)) === 't',
		'primary S3 pacing permits request',
		60000,
	);

	await control(client.m, 'fault', {
		route : 'A',
		fault : { kind: 'status', status: 500, method: 'GET', barrier, path: '/local-a/' + key.split('/').map(encodeURIComponent).join('/') },
	});

	const before = await stats('B');
	const pending = client.s3(1, f.pair, f.name, key);

	let reached = false;

	try {
		await control(client.m, 'barrier/wait', { route: 'A', barrier });
		reached = true;

		assert.equal((await stats('B')).operations.get, before.operations.get, 'secondary waits for primary failure');
	} finally {
		if (reached) await control(client.m, 'barrier/release', { route: 'A', barrier });
		else await control(client.m, 'fault/clear', { route: 'A' });
	}

	const fallback = await pending;

	assert.equal(fallback.status, 200);
	assert.equal(await fallback.text(), body);
	assert((await stats('B')).operations.get > before.operations.get);
	await control(client.m, 'fault/clear', { route: 'A' });
	assert.equal(await geoSql(client.m, 1, "SELECT count(*) FROM peer_state WHERE mode='manual_rejoin_required'"), '0');

	return ['T12-FOREGROUND:parallel-mutation-sequential-read', 'T12-RESOURCES:no-sync-scan'];
}
