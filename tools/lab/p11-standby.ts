import assert from 'node:assert/strict';
import { connect } from 'node:tls';

import { signHeaders } from '../../checks/s3s/sigv4';
import { PeerClient, geoSql, type GeoFixture, type Entity, type Pair } from './p11-client';
import { control } from './resources';
import { waitFor } from './system';

type Counters = { operations: Record<string, number> };

const changes = (c: Counters) => ['create', 'part', 'complete', 'put', 'delete', 'abort'].reduce((n, k) => n + c.operations[k], 0);
const stats = (client: PeerClient, route: string) => control(client.m, 'stats', { route }) as Promise<Counters>;

async function beforeBody(client: PeerClient, f: GeoFixture) {
	const url = new URL(`/${f.name}/p11-no-body`, `https://localhost:${client.m.ports.s3TwoLb}`);
	const signed = signHeaders({
		url,
		method      : 'PUT',
		accessKey   : f.pair.accessKeyId,
		secretKey   : f.pair.secretAccessKey,
		payloadHash : 'UNSIGNED-PAYLOAD',
		headers     : { 'content-length': '1048576' },
	});
	const status = await new Promise<number>((resolve, reject) => {
		const socket = connect(
			{ host: '127.0.0.1', port: Number(signed.url.port), servername: 'localhost', ca: client.ca, rejectUnauthorized: true, ALPNProtocols: ['http/1.1'] },
			() => {
				socket.write(
					`PUT ${signed.url.pathname} HTTP/1.1\r\n${Object.entries(signed.headers)
						.map(([name, value]) => `${name}: ${value}\r\n`)
						.join('')}Connection: close\r\n\r\n`,
				);
			},
		);

		let reply = '';

		socket.setTimeout(3000);

		socket.on('data', (chunk) => {
			reply += chunk.toString();

			const code = reply.match(/^HTTP\/1\.[01] (\d{3})\s/);

			if (code) {
				resolve(Number(code[1]));
				socket.destroy();
			} else if (reply.length > 16384) {
				socket.destroy();
				reject(new Error('standby_response_header_limit'));
			}
		});

		socket.on('error', () => reject(new Error('standby_raw_transport_failed')));

		socket.on('timeout', () => {
			socket.destroy();
			reject(new Error('standby_waited_for_body'));
		});
	});

	assert.equal(status, 503, 'standby rejects before client body');
}

export async function peerStandby(client: PeerClient, f: GeoFixture): Promise<string[]> {
	const cases: string[] = [],
		key = `p11-photo %+-${crypto.randomUUID()}/image.jpg`,
		body = 'photo bytes for peer reads';

	assert.equal(
		(await client.s3(0, f.pair, f.name, key, 'PUT', body, '', { 'content-type': 'image/jpeg', 'x-amz-meta-note': 'peer' })).status,
		200,
		'primary photo PUT',
	);

	await client.replicated(f.bucket, key);
	await beforeBody(client, f);

	await waitFor(
		async () =>
			(await geoSql(
				client.m,
				1,
				`SELECT NOT EXISTS(SELECT 1 FROM source_backpressure WHERE source_id='${f.sources[0]}' AND retry_at>clock_timestamp())`,
			)) === 't',
		'primary source cooldown elapsed',
		60000,
	);

	const a = await stats(client, 'A'),
		b = await stats(client, 'B');
	const get = await client.s3(1, f.pair, f.name, key);

	assert.equal(get.status, 200);
	assert.equal(await get.text(), body);
	assert.equal(get.headers.get('x-amz-meta-note'), 'peer');

	const etag = get.headers.get('etag');

	assert(etag);

	const afterA = await stats(client, 'A'),
		afterB = await stats(client, 'B');

	assert.equal(afterA.operations.get - a.operations.get, 1, 'primary S3 first');
	assert.equal(afterB.operations.get - b.operations.get, 0, 'no parallel replica GET');
	cases.push('T11-STANDBY:s3-read', 'T11-CATALOG:range-conditions');

	const head = await client.s3(1, f.pair, f.name, key, 'HEAD');

	assert.equal(head.status, 200);
	assert.equal(head.headers.get('content-length'), String(body.length));
	assert.equal((await head.arrayBuffer()).byteLength, 0);

	const range = await client.s3(1, f.pair, f.name, key, 'GET', undefined, '', { range: 'bytes=2-8' });

	assert.equal(range.status, 206);
	assert.equal(await range.text(), body.slice(2, 9));
	assert.equal(range.headers.get('content-range'), `bytes 2-8/${body.length}`);
	assert.equal((await client.s3(1, f.pair, f.name, key, 'GET', undefined, '', { 'if-none-match': etag })).status, 304);
	assert.equal((await client.s3(1, f.pair, f.name, key, 'GET', undefined, '', { 'if-match': '"wrong"' })).status, 412);

	const list = await client.s3(1, f.pair, f.name, '', 'GET', undefined, '?list-type=2');

	assert.equal(list.status, 200);
	assert((await list.text()).includes('image.jpg'), 'logical LIST');
	assert.equal((await client.s3(1, f.pair, f.name, 'p11-does-not-exist')).status, 404);
	cases.push('T11-READY:confirmed-404');

	const barrier = 'p11-sequential-fallback-' + crypto.randomUUID(),
		beforeB = await stats(client, 'B');

	await control(client.m, 'fault', {
		route : 'A',
		fault : { kind: 'status', status: 500, method: 'GET', barrier, path: '/local-a/' + key.split('/').map(encodeURIComponent).join('/') },
	});

	let requestStatus: number | undefined;

	const pending = client.s3(1, f.pair, f.name, key).then((response) => {
		requestStatus = response.status;

		return response;
	});

	let reached = false;

	try {
		await control(client.m, 'barrier/wait', { route: 'A', barrier });
		reached = true;

		assert.equal((await stats(client, 'B')).operations.get, beforeB.operations.get, 'fallback waits for primary failure');
	} catch {
		throw new Error(`peer_sequential_barrier_failed:${requestStatus ?? 'pending'}:reached=${reached}`);
	} finally {
		if (reached) await control(client.m, 'barrier/release', { route: 'A', barrier });
		else await control(client.m, 'fault/clear', { route: 'A' });
	}

	const fallback = await pending;

	assert.equal(fallback.status, 200);
	assert.equal(await fallback.text(), body);
	assert.equal((await stats(client, 'B')).operations.get, beforeB.operations.get + 1);
	await control(client.m, 'fault/clear', { route: 'A' });
	cases.push('T11-STANDBY:sequential-read');

	const baselineA = await stats(client, 'A'),
		baselineB = await stats(client, 'B');

	await beforeBody(client, f);

	for (const [method, query, headers, payload] of [
		['PUT', '', {}, 'forbidden'],
		['PUT', '', { 'x-amz-copy-source': `/${f.name}/${encodeURIComponent(key)}` }, undefined],
		['DELETE', '', {}, undefined],
		['DELETE', '?versionId=null', {}, undefined],
		['POST', '?delete', {}, '<Delete><Object><Key>p11-no-body</Key></Object></Delete>'],
		['POST', '?uploads', {}, undefined],
		['PUT', '?uploadId=00000000-0000-0000-0000-000000000001&partNumber=1', {}, 'x'],
		['POST', '?uploadId=00000000-0000-0000-0000-000000000001', {}, '<CompleteMultipartUpload/>'],
		['DELETE', '?uploadId=00000000-0000-0000-0000-000000000001', {}, undefined],
	] as [string, string, Record<string, string>, string | undefined][]) {
		const r = await client.s3(1, f.pair, f.name, 'p11-no-body', method, payload, query, headers);

		assert.equal(r.status, 503, 'standby S3 mutation');
		await r.text();
	}

	assert.equal(changes(await stats(client, 'A')), changes(baselineA));
	assert.equal(changes(await stats(client, 'B')), changes(baselineB));
	assert.equal(await geoSql(client.m, 1, 'SELECT count(*) FROM mutation_attempt'), '0');
	cases.push('T11-STANDBY:all-s3-writes');

	for (const path of ['/status', '/sites', `/sites/${client.m.geo!.sites[0].id}`, `/buckets/${f.bucket}`])
		assert.equal((await client.api(1, path)).status, 200, 'standby management GET');

	cases.push('T11-STANDBY:management-read');
	assert.equal((await client.api(1, '/buckets', 'POST', { name: 'forbidden', displayName: 'forbidden' })).status, 503);

	assert.equal(
		(await client.api(1, `/buckets/${f.bucket}`, 'PATCH', { displayName: 'forbidden' }, (await client.api(1, `/buckets/${f.bucket}`)).value.revision))
			.status,
		503,
	);

	cases.push('T11-STANDBY:business-writes');

	const auditBefore = await geoSql(client.m, 1, "SELECT count(*) FROM audit_event WHERE action LIKE '%reveal%'");
	const keyResource = await client.api(1, `/keys/${f.keyId}`);
	const reveal = await client.api<Pair>(1, `/keys/${f.keyId}/reveal`, 'POST', { reason: 'P11 local acceptance' }, keyResource.value.revision);

	assert.equal(reveal.status, 200);
	assert(reveal.value.secretAccessKey === f.pair.secretAccessKey, 'reveal material matches');

	assert.equal(
		BigInt(await geoSql(client.m, 1, "SELECT count(*) FROM audit_event WHERE action LIKE '%reveal%'")),
		BigInt(auditBefore) + 1n,
		'local reveal audit',
	);

	cases.push('T11-STANDBY:audited-reveal');
	assert.equal((await stats(client, 'A')).operations.list, baselineA.operations.list);
	assert.equal((await stats(client, 'B')).operations.list, baselineB.operations.list);
	cases.push('T11-STANDBY:no-scan');

	return cases;
}
