import assert from 'node:assert/strict';

import { expectedHash, expectReply, observed, type Call, type Check } from './p16-result.ts';

export async function versions(check: Check, call: Call, Bucket: string, prefix: string) {
	const Key = 'p16/versions/' + prefix + '/вложение + %.bin';
	const obj = { Bucket, Key };
	const first = Buffer.from('P16 first logical version');
	const second = Buffer.from('P16 second logical version');

	let firstId: string | undefined;
	let secondId: string | undefined;

	await check('versioning-mode', 'GET BucketVersioning reports Enabled after management policy', async () => {
		const result = expectReply(await call('get-bucket-versioning', { Bucket }), 200);

		assert.equal(result.Status, 'Enabled');

		return { status: result.Status };
	});

	await check('logical-versions', 'two logical version IDs on two pages and exact SHA-256 by version ID', async () => {
		firstId = expectReply(await call('put-object', obj, first), 200).VersionId;
		secondId = expectReply(await call('put-object', obj, second), 200).VersionId;

		assert(firstId && secondId && firstId !== 'null' && secondId !== 'null');
		assert.notEqual(firstId, secondId);

		const page = expectReply(await call('list-object-versions', { Bucket, Prefix: Key, MaxKeys: 1 }), 200);

		assert(page.IsTruncated && page.NextKeyMarker && page.NextVersionIdMarker);

		assert.deepEqual(
			page.Versions?.map((v) => [v.Key, v.VersionId, v.IsLatest]),
			[[Key, secondId, true]],
		);

		const next = expectReply(
			await call('list-object-versions', {
				Bucket,
				Prefix          : Key,
				MaxKeys         : 1,
				KeyMarker       : page.NextKeyMarker,
				VersionIdMarker : page.NextVersionIdMarker,
			}),
			200,
		);

		assert(!next.IsTruncated);

		assert.deepEqual(
			next.Versions?.map((v) => [v.Key, v.VersionId, v.IsLatest]),
			[[Key, firstId, false]],
		);

		const firstSha256 = expectedHash(await call('get-object', { ...obj, VersionId: firstId }), first);
		const secondSha256 = expectedHash(await call('get-object', obj), second);

		return { pages: 2, firstSha256, secondSha256 };
	});

	await check('delete-marker-and-exact-version-delete', 'marker hides head; deleting marker and latest exact version reveals the first version', async () => {
		assert(secondId);

		const mark = expectReply(await call('delete-object', obj), 204);

		assert(mark.DeleteMarker && mark.VersionId);
		expectReply(await call('get-object', obj), 404, 'NoSuchKey');

		const listed = expectReply(await call('list-object-versions', { Bucket, Prefix: Key }), 200);

		assert.deepEqual(
			listed.DeleteMarkers?.map((v) => [v.VersionId, v.IsLatest]),
			[[mark.VersionId, true]],
		);

		expectReply(await call('delete-object', { ...obj, VersionId: mark.VersionId }), 204);
		expectReply(await call('delete-object', { ...obj, VersionId: secondId }), 204);

		return { hiddenStatus: 404, sha256: expectedHash(await call('get-object', obj), first) };
	});
}

export async function nativeControls(check: Check, hydra: Call, native: Call, lock: Call, bucket: string, nativeBucket: string, lockBucket: string) {
	const Key = 'p16/native-lock-fixture';
	const versioning = { VersioningConfiguration: { Status: 'Enabled' } };

	await check('native-put-versioning', 'Hydra S3 mutation denied (403 AccessDenied); separate MinIO bucket accepts it and reports Enabled', async () => {
		expectReply(await native('create-bucket', { Bucket: nativeBucket }), 200);

		const reference = await native('put-bucket-versioning', { Bucket: nativeBucket, ...versioning });

		expectReply(reference, 200);
		assert.equal(expectReply(await native('get-bucket-versioning', { Bucket: nativeBucket }), 200).Status, 'Enabled');

		const result = await hydra('put-bucket-versioning', { Bucket: bucket, ...versioning });

		expectReply(result, 403, 'AccessDenied');

		return { hydra: observed(result), native: observed(reference), nativeReadback: 'Enabled' };
	});

	await check('native-get-lock-configuration', 'Hydra 501 NotImplemented; MinIO lock configuration Enabled on a separate bucket', async () => {
		expectReply(await lock('create-bucket', { Bucket: lockBucket, ObjectLockEnabledForBucket: true }), 200);

		const reference = await lock('get-object-lock-configuration', { Bucket: lockBucket });

		assert.equal(expectReply(reference, 200).ObjectLockConfiguration?.ObjectLockEnabled, 'Enabled');

		const result = await hydra('get-object-lock-configuration', { Bucket: bucket });

		expectReply(result, 501, 'NotImplemented');

		return { hydra: observed(result), native: observed(reference), nativeReadback: 'Enabled' };
	});

	await check('native-get-legal-hold', 'Hydra 403 AccessDenied; exact native MinIO object returns explicitly set OFF', async () => {
		const object = { Bucket: lockBucket, Key };

		expectReply(await lock('put-object', object, Buffer.from('P16 lock fixture')), 200);
		expectReply(await lock('put-object-legal-hold', { ...object, LegalHold: { Status: 'OFF' } }), 200);

		const reference = await lock('get-object-legal-hold', object);

		assert.equal(expectReply(reference, 200).LegalHold?.Status, 'OFF');

		const result = await hydra('get-object-legal-hold', { Bucket: bucket, Key });

		expectReply(result, 403, 'AccessDenied');

		return { hydra: observed(result), native: observed(reference), nativeReadback: 'OFF' };
	});
}
