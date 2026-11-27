import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';

import { PeerClient, geoSql, type GeoFixture } from './p11-client';

const digest = (value: Uint8Array) => createHash('sha256').update(value).digest();
const xml = (text: string, name: string) => {
	const value = text.match(new RegExp(`<${name}>([^<]+)</${name}>`))?.[1];

	assert(value, `missing ${name}`);

	return value;
};

export async function peerMultipart(client: PeerClient, f: GeoFixture): Promise<string[]> {
	const key = 'p11-multipart.jpg',
		q = (upload: string) => `?uploadId=${encodeURIComponent(upload)}`;
	const created = await client.s3(0, f.pair, f.name, key, 'POST', undefined, '?uploads', {
		'content-type'             : 'image/jpeg',
		'x-amz-meta-owner'         : 'peer',
		'x-amz-checksum-algorithm' : 'SHA256',
		'x-amz-checksum-type'      : 'COMPOSITE',
	});

	assert.equal(created.status, 200, 'primary MPU create');

	const upload = xml(await created.text(), 'UploadId');
	const parts = [Buffer.alloc(5 * 1024 * 1024, 41), Buffer.alloc(1024 * 1024, 72)];
	const checksums = parts.map((p) => digest(p).toString('base64'));
	const replies = await Promise.all(
		parts.map((p, i) => client.s3(0, f.pair, f.name, key, 'PUT', p, q(upload) + `&partNumber=${i + 1}`, { 'x-amz-checksum-sha256': checksums[i] })),
	);

	for (const r of replies) assert.equal(r.status, 200, 'primary part');

	const etags = replies.map((r) => {
		const value = r.headers.get('etag');

		assert(value, 'part ETag');

		return value;
	});

	await client.caughtUp();

	const listed = await client.s3(1, f.pair, f.name, key, 'GET', undefined, q(upload));

	assert.equal(listed.status, 200, 'standby ListParts');

	const list = await listed.text();

	for (let i = 0; i < 2; i++) {
		assert(list.includes(`<PartNumber>${i + 1}</PartNumber>`), 'accepted part visible');
		assert(list.includes(checksums[i]), 'part checksum retained');
	}

	const manifest =
		'<CompleteMultipartUpload>' +
		etags
			.map(
				(etag, i) =>
					`<Part><PartNumber>${i + 1}</PartNumber><ETag>${etag.replaceAll('"', '&quot;')}</ETag><ChecksumSHA256>${checksums[i]}</ChecksumSHA256></Part>`,
			)
			.join('') +
		'</CompleteMultipartUpload>';
	const denied = await client.s3(1, f.pair, f.name, key, 'POST', manifest, q(upload));

	assert.equal(denied.status, 503, 'standby Complete guard');
	await denied.text();

	const done = await client.s3(0, f.pair, f.name, key, 'POST', manifest, q(upload));

	assert.equal(done.status, 200, 'primary Complete');

	const receipt = await done.text();

	assert(!receipt.includes('<Error>'), 'Complete receipt');

	const composite =
		createHash('sha256')
			.update(Buffer.concat(parts.map(digest)))
			.digest('base64') + '-2';

	assert(receipt.includes(composite), 'logical Complete checksum');
	await client.caughtUp();

	const get = await client.s3(1, f.pair, f.name, key, 'GET', undefined, '', { 'x-amz-checksum-mode': 'ENABLED' });

	assert.equal(get.status, 200, 'completed standby GET');
	assert.equal(get.headers.get('x-amz-checksum-sha256'), composite, 'logical checksum on standby');

	assert.equal(
		createHash('sha256')
			.update(new Uint8Array(await get.arrayBuffer()))
			.digest('hex'),
		createHash('sha256').update(Buffer.concat(parts)).digest('hex'),
		'MPU byte oracle',
	);

	const phases = await geoSql(client.m, 1, `SELECT state||':'||cleanup_state FROM multipart_upload WHERE logical_upload_id='${upload}'`);

	assert.equal(phases, 'completed:clean', 'MPU terminal projection');

	const abort = await client.s3(0, f.pair, f.name, 'p11-abort', 'POST', undefined, '?uploads');

	assert.equal(abort.status, 200);

	const abortId = xml(await abort.text(), 'UploadId');

	assert.equal((await client.s3(0, f.pair, f.name, 'p11-abort', 'DELETE', undefined, q(abortId))).status, 204, 'primary Abort');
	await client.caughtUp();

	assert.equal(
		await geoSql(client.m, 1, `SELECT state||':'||cleanup_state FROM multipart_upload WHERE logical_upload_id='${abortId}'`),
		'aborted:clean',
		'Abort cleanup projection',
	);

	assert.equal(await geoSql(client.m, 1, 'SELECT count(*) FROM mutation_attempt'), '0', 'standby has no native intents');

	return ['T11-MULTIPART:complete-receipt', 'T11-MULTIPART:abort', 'T11-MULTIPART:secondary-no-dispatch'];
}
