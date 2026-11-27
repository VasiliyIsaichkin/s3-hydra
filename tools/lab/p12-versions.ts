import assert from 'node:assert/strict';

import { type GeoFixture } from './p11-client';
import { AutonomousClient } from './p12-client';
import { policy } from './p12-conflicts';
import { element } from './p12-multipart';
import { rawObject } from './p12-native';
import { waitFor } from './system';

export async function autonomousVersions(client: AutonomousClient, f: GeoFixture) {
	await policy(client, f, { versioningMode: 'enabled', conflictMode: 'primary_site' });

	const key = 'p12-same-payload-' + crypto.randomUUID(),
		body = 'same payload distinct logical history',
		ids: string[] = [];

	for (const site of [0, 1] as const) {
		const r = await client.s3(site, f.pair, f.name, key, 'PUT', body);

		assert.equal(r.status, 200);

		const id = r.headers.get('x-amz-version-id');

		assert(id && id !== 'null');
		ids.push(id);
		await r.arrayBuffer();
		await client.bothCaughtUp();
	}

	assert.notEqual(ids[0], ids[1]);

	const listed: string[] = [];

	let query = '?versions&max-keys=1&prefix=' + encodeURIComponent(key);

	for (let page = 0; page < 3; page++) {
		const r = await client.s3(0, f.pair, f.name, '', 'GET', undefined, query);

		assert.equal(r.status, 200);

		const xml = await r.text();

		for (const match of xml.matchAll(/<VersionId>([^<]+)<\/VersionId>/g)) listed.push(match[1]);
		if (!xml.includes('<IsTruncated>true</IsTruncated>')) break;

		query =
			'?versions&max-keys=1&prefix=' +
			encodeURIComponent(key) +
			'&key-marker=' +
			encodeURIComponent(element(xml, 'NextKeyMarker')) +
			'&version-id-marker=' +
			encodeURIComponent(element(xml, 'NextVersionIdMarker'));
	}

	assert.deepEqual([...listed].sort(), [...ids].sort(), 'maxKeys1 never skips a logical version');

	const current = await client.s3(0, f.pair, f.name, key);

	assert.equal(current.status, 200);
	assert.equal(current.headers.get('x-amz-version-id'), ids[1], 'known descendant wins even from non-primary');

	const modified = current.headers.get('last-modified');

	assert(modified);
	await current.arrayBuffer();
	assert.equal((await client.s3(1, f.pair, f.name, key, 'HEAD', undefined, '', { 'if-modified-since': modified })).status, 304);

	const range = await client.s3(1, f.pair, f.name, key, 'GET', undefined, '?versionId=' + ids[0], { range: 'bytes=2-8' });

	assert.equal(range.status, 206);
	assert.equal(await range.text(), body.slice(2, 9));

	for (const id of [ids[1], ids[0]]) {
		const d = await client.s3(1, f.pair, f.name, key, 'DELETE', undefined, '?versionId=' + id);

		assert.equal(d.status, 204);
		await d.arrayBuffer();
		await client.bothCaughtUp();

		for (const site of [0, 1] as const) {
			const r = await client.s3(site, f.pair, f.name, key);

			assert.equal(r.status, id === ids[1] ? 200 : 404, 'exact deletion exposes only a surviving version');

			if (id === ids[1]) {
				assert.equal(r.headers.get('x-amz-version-id'), ids[0]);
				assert.equal(await r.text(), body);
			} else await r.arrayBuffer();

			const removed = await client.s3(site, f.pair, f.name, key, 'GET', undefined, '?versionId=' + id);

			assert.equal(removed.status, 404);
			await removed.arrayBuffer();
		}
	}

	await waitFor(
		async () => {
			for (const source of [0, 1] as const) {
				const r = await rawObject(client, source, key);

				await r.arrayBuffer();

				if (r.status !== 404) return false;
			}

			return true;
		},
		'all mapped native versions deleted',
		60000,
	);

	return ['T12-VERSIONS:same-payload', 'T12-VERSIONS:tuple-pagination', 'T12-VERSIONS:selection-dates-conditions', 'T12-VERSIONS:exact-delete'];
}
