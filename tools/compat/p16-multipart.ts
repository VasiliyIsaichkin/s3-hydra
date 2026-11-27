import assert from 'node:assert/strict';

import { copySource, expectedHash, expectMetadata, expectReply, observed, type Call, type Check, type Part } from './p16-result.ts';

const MiB = 1024 * 1024;

function part(result: Part | undefined, PartNumber: number): Part {
	assert(result?.ETag);

	return { PartNumber, ETag: result.ETag, ChecksumCRC32: result.ChecksumCRC32, ChecksumCRC64NVME: result.ChecksumCRC64NVME };
}

export async function multipart(c: Check, call: Call, Bucket: string, Prefix: string) {
	const Key = Prefix + 'a/сборка + %.bin';
	const secondKey = Prefix + 'b/abort';
	const source = Prefix + 'input/копируем + %25.bin';
	const initial = Buffer.alloc(5 * MiB, 0x21);
	const first = Buffer.alloc(5 * MiB, 0x97);
	const second = Buffer.alloc(MiB, 0x5d);

	let UploadId: string | undefined;
	let abortId: string | undefined;
	let original: Part | undefined;
	let replacement: Part | undefined;
	let tail: Part | undefined;

	function fields() {
		assert(UploadId);

		return { Bucket, Key, UploadId };
	}

	await c('multipart-create', 'two open upload IDs', async () => {
		UploadId = expectReply(await call('create-multipart-upload', { Bucket, Key, Metadata: { fixture: 'p16' } }), 200).UploadId;
		abortId = expectReply(await call('create-multipart-upload', { Bucket, Key: secondKey }), 200).UploadId;

		assert(UploadId && abortId);
		assert.notEqual(UploadId, abortId);

		return { created: 2 };
	});

	await c('multipart-list-uploads', 'two MaxUploads=1 pages with exact keys and upload IDs', async () => {
		assert(UploadId && abortId);

		const one = expectReply(await call('list-multipart-uploads', { Bucket, Prefix, MaxUploads: 1 }), 200);

		assert(one.IsTruncated && one.NextKeyMarker && one.NextUploadIdMarker);

		assert.deepEqual(
			one.Uploads?.map((v) => [v.Key, v.UploadId]),
			[[Key, UploadId]],
		);

		const two = expectReply(
			await call('list-multipart-uploads', {
				Bucket,
				Prefix,
				MaxUploads     : 1,
				KeyMarker      : one.NextKeyMarker,
				UploadIdMarker : one.NextUploadIdMarker,
			}),
			200,
		);

		assert(!two.IsTruncated);

		assert.deepEqual(
			two.Uploads?.map((v) => [v.Key, v.UploadId]),
			[[secondKey, abortId]],
		);

		return { pages: 2, uploads: 2 };
	});

	await c('multipart-upload', '5 MiB and 1 MiB parts with ETags', async () => {
		const a = await call('upload-part', { ...fields(), PartNumber: 1, ContentLength: initial.length }, initial);
		const b = await call('upload-part', { ...fields(), PartNumber: 2, ContentLength: second.length }, second);

		original = part(expectReply(a, 200), 1);
		tail = part(expectReply(b, 200), 2);

		return { bytes: [initial.length, second.length], wire: [a.wire, b.wire] };
	});

	await c('multipart-replace', 'part 1 replacement has a distinct ETag', async () => {
		assert(original);

		const reply = await call('upload-part', { ...fields(), PartNumber: 1, ContentLength: first.length }, first);

		replacement = part(expectReply(reply, 200), 1);

		assert.notEqual(replacement.ETag, original.ETag);

		return { bytes: first.length, wire: reply.wire };
	});

	await c('multipart-copy-part', 'UploadPartCopy replaces part 2 with ranged source bytes', async () => {
		const other = Buffer.alloc(5 * MiB + 2, 0x86);

		other[0] = 0x00;
		other[MiB + 1] = 0xff;

		expectReply(await call('put-object', { Bucket, Key: source }, other), 200);

		const reply = await call('upload-part-copy', {
			...fields(),
			PartNumber      : 2,
			CopySource      : copySource(Bucket, source),
			CopySourceRange : 'bytes=1-' + MiB,
		});

		tail = part(expectReply(reply, 200).CopyPartResult, 2);

		second.fill(0x86);

		return { ...observed(reply), copiedBytes: second.length };
	});

	await c('multipart-list-parts', 'two pages show current ETag for each part', async () => {
		assert(replacement && tail);

		const one = expectReply(await call('list-parts', { ...fields(), MaxParts: 1 }), 200);

		assert(one.IsTruncated && one.NextPartNumberMarker);

		assert.deepEqual(
			one.Parts?.map((v) => [v.PartNumber, v.ETag]),
			[[1, replacement.ETag]],
		);

		const two = expectReply(
			await call('list-parts', {
				...fields(),
				MaxParts         : 1,
				PartNumberMarker : String(one.NextPartNumberMarker),
			}),
			200,
		);

		assert(!two.IsTruncated);

		assert.deepEqual(
			two.Parts?.map((v) => [v.PartNumber, v.ETag]),
			[[2, tail.ETag]],
		);

		return { pages: 2, parts: 2 };
	});

	let receipt: string | undefined;

	function completion() {
		assert(replacement && tail);

		return { ...fields(), MultipartUpload: { Parts: [replacement, tail] } };
	}

	await c('multipart-complete', '200 with ETag, metadata and exact 6 MiB object SHA-256', async () => {
		const reply = await call('complete-multipart-upload', completion());

		receipt = expectReply(reply, 200).ETag;

		assert(receipt);

		const sha256 = expectedHash(await call('get-object', { Bucket, Key }), Buffer.concat([first, second]));

		const metadata = expectMetadata(await call('head-object', { Bucket, Key }), { fixture: 'p16' });

		return { ...observed(reply), sha256, bytes: first.length + second.length, ...metadata };
	});

	await c('multipart-complete-retry', 'same completion receipt and unchanged SHA-256 on an identical retry', async () => {
		assert(receipt);

		const retry = await call('complete-multipart-upload', completion());

		assert.equal(expectReply(retry, 200).ETag, receipt);

		return { ...observed(retry), sha256: expectedHash(await call('get-object', { Bucket, Key }), Buffer.concat([first, second])) };
	});

	await c('multipart-abort', '204, then NoSuchUpload and no remaining open uploads', async () => {
		assert(abortId);

		const older = { Bucket, Key: secondKey, UploadId: abortId };

		expectReply(await call('abort-multipart-upload', older), 204);
		expectReply(await call('list-parts', older), 404, 'NoSuchUpload');
		assert.equal(expectReply(await call('list-multipart-uploads', { Bucket, Prefix }), 200).Uploads?.length ?? 0, 0);

		return { abort: 204, listParts: 404, open: 0 };
	});
}
