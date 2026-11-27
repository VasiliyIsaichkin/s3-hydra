import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { request } from 'node:https';
import { Readable } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';

import { streamingReceipt } from './p16-objects.ts';
import { cliDriver, cliWire } from './p16-process.ts';
import { expectedHash, expectReply, Observation, observed, safeCode, type Check, type Input, type Mode, type Reply } from './p16-result.ts';
import { sdkDriver } from './p16-sdk.ts';

async function presignedRequest(endpoint: string, urlText: string, caPath: string, method: 'GET' | 'PUT', data?: Buffer): Promise<Reply> {
	const url = new URL(urlText);

	assert.equal(url.origin, endpoint, 'presigned origin is the owned endpoint');
	assert.equal(url.searchParams.get('X-Amz-Algorithm'), 'AWS4-HMAC-SHA256');
	assert.match(url.searchParams.get('X-Amz-Signature') ?? '', /^[0-9a-f]{64}$/i);

	const ca = await readFile(caPath);

	return new Promise((resolve, reject) => {
		const req = request(url, { method, ca, headers: data ? { 'content-length': data.length } : {}, signal: AbortSignal.timeout(30000) }, (response) => {
			const chunks: Buffer[] = [];

			response.on('data', (part: Buffer) => chunks.push(part));
			response.once('error', reject);

			response.once('end', () => {
				const body = Buffer.concat(chunks);
				const status = response.statusCode ?? null;

				resolve({
					status,
					body,
					code   : (status ?? 0) >= 400 ? safeCode(/<Code>([^<]+)<\/Code>/.exec(body.toString('utf8'))?.[1]) : undefined,
					fields : { ETag: response.headers.etag },
				});
			});
		});

		req.once('error', reject);
		req.end(data);
	});
}

async function checkUrls(check: Check, input: Input, key: string, sign: (key: string, expires: number) => Promise<string>, data: Buffer) {
	const get = (url: string) => presignedRequest(input.siteOne.endpoint, url, input.ca, 'GET');

	await check('presigned-get', 'SigV4 presigned GET without client credentials and exact SHA-256', async () => ({
		sha256: expectedHash(await get(await sign(key, 30)), data),
	}));

	await check('presigned-expiry', 'fresh URL reads the object; the same URL receives 403 after expiry', async () => {
		const url = await sign(key, 3);
		const sha256 = expectedHash(await get(url), data);

		await delay(4200);

		const expired = await get(url);

		expectReply(expired, 403, 'AccessDenied');

		return { liveSha256: sha256, expired: observed(expired) };
	});
}

export async function cliStreaming(check: Check, input: Input, mode: Mode, directory: string, driver: Awaited<ReturnType<typeof cliDriver>>) {
	const { bucket: Bucket } = input.siteOne;
	const Key = 'p16/cli/' + mode + '/поток + %25.bin';
	const body = Buffer.alloc(320 * 1024 + 13, 0x53);
	const uri = 's3://' + Bucket + '/' + Key;

	await check('streaming', 'aws s3 cp stdin and verified SHA-256 on download', async () => {
		const transfer = await driver.child(['--debug', 's3', 'cp', '-', uri, '--expected-size', String(body.length), '--no-progress'], body);
		const wire = cliWire(transfer.stderr);

		if (transfer.exit !== 0) throw new Observation({ exit: transfer.exit, wire });
		return { wire, bytes: body.length, sha256: expectedHash(await driver.call('get-object', { Bucket, Key }), body) };
	});

	const sign = async (key: string, expires: number) => {
		const response = await driver.child(['s3', 'presign', 's3://' + Bucket + '/' + key, '--expires-in', String(expires)]);

		if (response.exit !== 0) throw new Observation({ exit: response.exit });
		return response.stdout.trim();
	};

	await checkUrls(check, input, Key, sign, body);

	await check('bad-signature', '403 SignatureDoesNotMatch for a known access key and a wrong secret', async () => {
		const bad = await cliDriver({ ...input, directory }, input.siteOne, mode, 'not-the-fixture-secret');
		const result = await bad.call('get-object', { Bucket, Key });

		expectReply(result, 403, 'SignatureDoesNotMatch');

		return observed(result);
	});
}

export async function sdkStreaming(check: Check, input: Input, mode: Mode, driver: ReturnType<typeof sdkDriver>) {
	const { bucket: Bucket, endpoint } = input.siteOne;
	const prefix = 'p16/sdk/' + mode + '/';
	const Key = prefix + 'поток + %25.bin';
	const body = Buffer.alloc(300 * 1024 + 29, 0x71);
	const data = Buffer.from('p16 presigned exact bytes');

	await check('streaming', 'Node stream through SDK, checksum trailer in default mode, and independent SHA-256', async () => {
		const upload = await driver.call(
			'put-object',
			{ Bucket, Key, ContentLength: body.length },
			Readable.from([body.subarray(0, 65537), body.subarray(65537)]),
		);
		const receipt = streamingReceipt(upload, await driver.call('get-object', { Bucket, Key }), body);

		if (!!upload.wire?.trailer !== (mode === 'default')) throw new Observation(receipt);
		return { ...receipt, bytes: body.length };
	});

	await checkUrls(check, input, Key, (key, expires) => driver.sign('get', key, expires), body);

	await check('bad-signature', '403 SignatureDoesNotMatch for a known access key and a wrong secret', async () => {
		const bad = sdkDriver(input.siteOne, mode, 'not-the-fixture-secret');

		try {
			const result = await bad.call('get-object', { Bucket, Key });

			expectReply(result, 403, 'SignatureDoesNotMatch');

			return observed(result);
		} finally {
			bad.close();
		}
	});

	await check('presigned-put', 'SigV4 presigned PUT and independent GET SHA-256', async () => {
		const key = prefix + 'загрузка + %.bin';
		const result = await presignedRequest(endpoint, await driver.sign('put', key), input.ca, 'PUT', data);

		expectReply(result, 200);

		return { status: result.status, sha256: expectedHash(await driver.call('get-object', { Bucket, Key: key }), data) };
	});

	await check('presigned-upload-part', 'SigV4 UploadPart via URL; complete and verify object SHA-256', async () => {
		const key = prefix + 'часть + %25.bin';
		const object = { Bucket, Key: key };
		const { UploadId } = expectReply(await driver.call('create-multipart-upload', object), 200);

		assert(UploadId);

		const url = await driver.sign('upload-part', key, 30, UploadId);
		const part = expectReply(await presignedRequest(endpoint, url, input.ca, 'PUT', data), 200);

		assert(part.ETag);

		expectReply(
			await driver.call('complete-multipart-upload', { ...object, UploadId, MultipartUpload: { Parts: [{ PartNumber: 1, ETag: part.ETag }] } }),
			200,
		);

		return { status: 200, sha256: expectedHash(await driver.call('get-object', object), data) };
	});
}
