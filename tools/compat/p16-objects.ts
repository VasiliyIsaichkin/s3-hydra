import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';

import { copySource, expectedHash, expectMetadata, expectReply, Observation, observed, type Call, type Check, type Mode, type Reply } from './p16-result.ts';

export async function objects(c: Check, call: Call, Bucket: string, Prefix: string, mode: Mode) {
	const Key = Prefix + 'вложение/фото + %25 файл.bin';
	const copied = Prefix + 'вложение/копия + %.bin';
	const anchor = Prefix + 'a/anchor';
	const body = Buffer.from('p16 независимая проверка bytes\n');
	const replacement = Buffer.from('p16 новая редакция файла');
	const metadata = { fixture: 'p16', state: 'original' };
	const obj = { Bucket, Key };
	const put = (key: string, data: Buffer, meta: Record<string, string> = metadata) =>
		call('put-object', { Bucket, Key: key, ContentType: 'application/octet-stream', Metadata: meta }, data);
	const get = (key: string) => call('get-object', { Bucket, Key: key });
	const head = (key: string) => call('head-object', { Bucket, Key: key });

	await c('put-and-sigv4', '200, SigV4, checksum per mode', async () => {
		const result = await put(Key, body);

		expectReply(result, 200);

		const w = result.wire;
		const sum = !!(w?.checksumHeaders.length || w?.trailer);

		if (!w?.sigV4 || sum !== (mode === 'default')) throw new Observation(observed(result));
		return observed(result);
	});

	await c('get-bytes-and-checksum', '200, exact SHA-256 and checksum request per mode; record returned checksum headers', async () => {
		const result = await get(Key);
		const sha256 = expectedHash(result, body);
		const enabled = result.wire?.checksumMode === 'ENABLED';
		const responseAlgorithms = ['ChecksumCRC32', 'ChecksumCRC64NVME'].filter((name) => name in result.fields);
		const actual = { ...observed(result), sha256, responseAlgorithms };

		if (enabled !== (mode === 'default')) throw new Observation(actual);
		return actual;
	});

	await c('head-metadata', '200, exact length, ETag, metadata and type', async () => {
		const reply = await head(Key);
		const response = expectReply(reply, 200);
		const actual = { ...observed(reply), hasETag: !!response.ETag, bytes: response.ContentLength, type: response.ContentType, metadata: response.Metadata };

		if (!response.ETag || response.ContentLength !== body.length || response.ContentType !== 'application/octet-stream') throw new Observation(actual);
		return { ...actual, ...expectMetadata(reply, metadata) };
	});

	await c('list-pages', 'exact Unicode, plus, percent and spaces on MaxKeys=1 pages', async () => {
		expectReply(await put(anchor, body), 200);

		const keys: string[] = [];

		let ContinuationToken: string | undefined;

		for (let i = 0; i < 2; i++) {
			const page = expectReply(await call('list-objects-v2', { Bucket, Prefix, MaxKeys: 1, ContinuationToken }), 200);

			assert.equal(page.IsTruncated, i === 0);
			assert.equal(page.Contents?.length, 1);
			assert(page.Contents?.[0].Key);
			keys.push(page.Contents[0].Key);
			ContinuationToken = page.NextContinuationToken;

			assert.equal(!!ContinuationToken, i === 0);
		}

		if (keys[0] !== anchor || keys[1] !== Key) throw new Observation({ pages: 2, keys });
		return { pages: 2, keys };
	});

	await c('range', '206, exact Content-Range and SHA-256 of bytes 2–8', async () => {
		const result = await call('get-object', { ...obj, Range: 'bytes=2-8' });
		const sha256 = expectedHash(result, body.subarray(2, 9), 206);

		assert.equal(result.fields.ContentRange, 'bytes 2-8/' + body.length);

		return { status: 206, sha256, contentRange: result.fields.ContentRange };
	});

	for (const [status, params] of [
		[304, { IfNoneMatch: true }],
		[412, { IfMatch: '"different"' }],
		[416, { Range: 'bytes=100000-' }],
	] as const) {
		await c('status-' + status, String(status), async () => {
			const opts = 'IfNoneMatch' in params ? { IfNoneMatch: expectReply(await head(Key), 200).ETag } : params;
			const response = await call('get-object', { ...obj, ...opts });

			expectReply(response, status);

			return observed(response);
		});
	}

	await c('copy', '200, exact CopySource key, bytes and original metadata', async () => {
		const response = expectReply(await call('copy-object', { Bucket, Key: copied, CopySource: copySource(Bucket, Key) }), 200);

		assert(response.CopyObjectResult?.ETag);

		const sha256 = expectedHash(await get(copied), body);

		return { status: 200, sha256, ...expectMetadata(await head(copied), metadata) };
	});

	await c('overwrite', '200, new body, ETag and metadata replace old values', async () => {
		const current = expectReply(await head(Key), 200).ETag;
		const next = { state: 'new' };

		expectReply(await put(Key, replacement, next), 200);

		const after = await head(Key);

		assert.notEqual(expectReply(after, 200).ETag, current);

		return { status: 200, sha256: expectedHash(await get(Key), replacement), ...expectMetadata(after, next) };
	});

	await c('bad-checksum', '400 BadDigest and no committed object', async () => {
		const bad = { Bucket, Key: Prefix + 'bad-checksum' };
		const response = await call('put-object', { ...bad, ChecksumSHA256: Buffer.alloc(32).toString('base64') }, body);

		expectReply(response, 400, 'BadDigest');

		const after = await call('get-object', bad);

		expectReply(after, 404, 'NoSuchKey');

		return { write: observed(response), read: observed(after) };
	});

	await c('delete', '204 for each fixture key, then 404 and empty prefix', async () => {
		const deletes = [];

		for (const object of [Key, copied, anchor]) deletes.push(await deleteOwned(call, Bucket, object));

		expectReply(await get(Key), 404, 'NoSuchKey');
		assert.equal(expectReply(await call('list-objects-v2', { Bucket, Prefix }), 200).Contents?.length ?? 0, 0);

		return { deleted: 3, getStatus: 404, deletes };
	});
}

async function deleteOwned(call: Call, Bucket: string, Key: string) {
	const results = [];

	// These are exact, unversioned fixture objects with no other client writers.
	for (let attempt = 0; attempt < 5; attempt++) {
		const response = await call('delete-object', { Bucket, Key });

		results.push(observed(response));

		if (response.status === 204 && !response.code) return results;
		if (response.status !== 409 || response.code !== 'OperationAborted') break;
		await delay(150 * 2 ** attempt);
	}

	throw new Observation({ attempts: results });
}

export function streamingReceipt(upload: Reply, download: Reply, data: Buffer) {
	expectReply(upload, 200);

	return { put: observed(upload), sha256: expectedHash(download, data) };
}
