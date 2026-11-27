import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';

import { type Entity, type GeoFixture, type Pair, geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { processReady } from './p12-foreground';
import { control } from './resources';
import { waitFor } from './system';

export const element = (text: string, name: string) => {
	const value = text.match(new RegExp(`<${name}>([^<]+)</${name}>`))?.[1];

	assert(value, `missing ${name}`);

	return value.replaceAll('&quot;', '"').replaceAll('&amp;', '&');
};
const hash = (bytes: Uint8Array) => createHash('sha256').update(bytes).digest();
export const completeXml = (parts: { etag: string; checksum?: string }[]) =>
	'<CompleteMultipartUpload>' +
	parts
		.map(
			(p, i) =>
				`<Part><PartNumber>${i + 1}</PartNumber><ETag>${p.etag.replaceAll('"', '&quot;')}</ETag>${p.checksum ? `<ChecksumSHA256>${p.checksum}</ChecksumSHA256>` : ''}</Part>`,
		)
		.join('') +
	'</CompleteMultipartUpload>';

export async function autonomousMultipart(client: AutonomousClient, f: GeoFixture) {
	const key = 'p12-handoff-' + crypto.randomUUID();
	const first = Buffer.alloc(5 * 1048576, 31),
		last = Buffer.alloc(1048576, 75);
	const source = key + '-copy';
	const put = await client.s3(0, f.pair, f.name, source, 'PUT', last);

	assert.equal(put.status, 200);

	const sourceEtag = put.headers.get('etag');

	assert(sourceEtag);
	await put.arrayBuffer();

	const create = await client.s3(0, f.pair, f.name, key, 'POST', undefined, '?uploads', {
		'x-amz-checksum-algorithm' : 'SHA256',
		'x-amz-checksum-type'      : 'COMPOSITE',
		'x-amz-meta-handoff'       : 'preserved',
	});

	assert.equal(create.status, 200);

	const upload = element(await create.text(), 'UploadId');
	const q = '?uploadId=' + encodeURIComponent(upload);
	const p1 = await client.s3(0, f.pair, f.name, key, 'PUT', first, q + '&partNumber=1', { 'x-amz-checksum-sha256': hash(first).toString('base64') });

	assert.equal(p1.status, 200);

	const etag1 = p1.headers.get('etag');

	assert(etag1);
	await p1.arrayBuffer();
	await client.bothCaughtUp();

	for (const index of [2, 3]) await control(client.m, 'stop', { index, hard: true });
	try {
		const status = await client.api(0, '/uploads/' + upload);

		assert.equal(status.status, 200);

		const transfer = await client.api(
			0,
			`/uploads/${upload}/handoff`,
			'POST',
			{ targetSiteId: client.m.geo!.sites[1].id, reason: 'Локальная передача P12' },
			status.value.revision,
		);

		assert.equal(transfer.status, 202);

		await waitFor(
			async () => (await geoSql(client.m, 0, `SELECT state FROM multipart_handoff WHERE upload_id='${upload}'`)) === 'granted',
			'old owner durable grant',
			30000,
		);

		const attempts = await geoSql(
			client.m,
			0,
			`SELECT count(*) FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id='${upload}'`,
		);
		const stale = await client.s3(0, f.pair, f.name, key, 'PUT', last, q + '&partNumber=2', { 'x-amz-checksum-sha256': hash(last).toString('base64') });

		assert.notEqual(stale.status, 200, 'closed owner epoch rejects part');
		await stale.arrayBuffer();

		assert.equal(
			await geoSql(
				client.m,
				0,
				`SELECT count(*) FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id='${upload}'`,
			),
			attempts,
			'no old epoch native part dispatch',
		);
	} finally {
		for (const index of [2, 3]) {
			await control(client.m, 'restart', { index });
			await processReady(client, index);
		}
	}

	await waitFor(
		async () => {
			const r = await client.api<Entity & { ownerSiteId: string; dispatchClosed: boolean }>(1, '/uploads/' + upload);

			return r.status === 200 && r.value.ownerSiteId === client.m.geo!.sites[1].id && !r.value.dispatchClosed;
		},
		'verified new owner',
		60000,
	);

	await client.bothCaughtUp();

	const listed = await client.s3(1, f.pair, f.name, key, 'GET', undefined, q);

	assert.equal(listed.status, 200);
	assert((await listed.text()).includes(hash(first).toString('base64')));

	const copyHeaders = { 'x-amz-copy-source': '/' + f.name + '/' + source, 'x-amz-copy-source-if-match': sourceEtag };

	for (const operations of [['multipart_write'], ['get_object']]) {
		const limited = await client.api<{ key: Entity; sensitive: Pair }>(1, '/keys', 'POST', {
			name        : 'P12 handoff scope',
			principalId : f.principal,
			grants      : [{ bucketId: f.bucket, mode: 'advanced', operations }],
		});

		assert.equal(limited.status, 201);

		const denied = await client.s3(1, limited.value.sensitive, f.name, key, 'PUT', undefined, q + '&partNumber=2', copyHeaders);

		assert.equal(denied.status, 403, 'both source read and destination multipart grants remain required after handoff');
		await denied.arrayBuffer();
	}

	const rejected = await client.s3(1, f.pair, f.name, key, 'PUT', undefined, q + '&partNumber=2', {
		...copyHeaders,
		'x-amz-copy-source-if-match': '"wrong"',
	});

	assert.equal(rejected.status, 412);
	await rejected.arrayBuffer();

	const copied = await client.s3(1, f.pair, f.name, key, 'PUT', undefined, q + '&partNumber=2', copyHeaders);

	assert.equal(copied.status, 200);

	const etag2 = element(await copied.text(), 'ETag');
	const manifest = completeXml([
		{ etag: etag1, checksum: hash(first).toString('base64') },
		{ etag: etag2, checksum: hash(last).toString('base64') },
	]);
	const done = await client.s3(1, f.pair, f.name, key, 'POST', manifest, q);

	assert.equal(done.status, 200);

	const receipt = await done.text();

	assert(!receipt.includes('<Error>'));

	const checksum = hash(Buffer.concat([hash(first), hash(last)])).toString('base64') + '-2';

	assert(receipt.includes(checksum));

	const retry = await client.s3(1, f.pair, f.name, key, 'POST', manifest, q);

	assert.equal(retry.status, 200);
	assert.equal(await retry.text(), receipt);
	await client.bothCaughtUp();

	for (const site of [0, 1] as const) {
		const r = await client.s3(site, f.pair, f.name, key, 'GET', undefined, '', { 'x-amz-checksum-mode': 'ENABLED' });

		assert.equal(r.status, 200);
		assert.equal(r.headers.get('x-amz-checksum-sha256'), checksum);
		assert.equal(r.headers.get('x-amz-meta-handoff'), 'preserved');
		assert.equal(hash(new Uint8Array(await r.arrayBuffer())).toString('hex'), hash(Buffer.concat([first, last])).toString('hex'));
	}

	return ['T12-MPU:handoff', 'T12-MPU:old-owner', 'T12-MPU:copy-scopes', 'T12-NATIVE:checksum'];
}
