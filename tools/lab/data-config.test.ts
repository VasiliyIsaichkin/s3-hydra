import { test } from 'bun:test';
import assert from 'node:assert/strict';

import { parseArgs } from './args';
import { caddyConfig } from './fixtures';
import { compose } from './fixtures';
import { createManifest } from './model';

test('application S3 has its own HTTPS LB without changing management origin', () => {
	const manifest = createManifest('site', 505);
	const config = caddyConfig(manifest);

	assert('s3' in config.apps.http.servers, 'P05 requires a dedicated S3 TLS route');
	assert('management' in config.apps.http.servers);
	assert.equal(config.apps.http.servers.sourceA.routes[0].handle[0].transport.compression, false, 'S3 bytes must not be transparently decompressed');
});

test('P05 local target is exposed by the existing lab runner', () => {
	assert.equal(parseArgs(['test', '--stage', 'P05', '--profile', 'site']).stage, 'P05');
});

test('P06 target is exposed explicitly instead of falling through to P01', () => {
	assert.equal(parseArgs(['test', '--stage', 'P06', '--profile', 'site']).stage, 'P06');
});

test('P07 versions target is available as an explicit local stage', () => {
	assert.equal(parseArgs(['test', '--stage', 'P07', '--profile', 'site']).stage, 'P07');
});

test('P08 multipart target is available as an explicit local stage', () => {
	assert.equal(parseArgs(['test', '--stage', 'P08', '--profile', 'site']).stage, 'P08');
});

test('source TLS front doors have independent TCP fault ports', () => {
	const manifest = createManifest('site', 606, 'minio');

	assert.equal(typeof manifest.ports.edgeA, 'number');
	assert.equal(typeof manifest.ports.edgeB, 'number');
});

test('native data fixture is explicit and does not change foundation default', () => {
	const current = createManifest('site', 505, 'minio');

	assert.equal(current.sourceFixture, 'minio');
	assert.equal(createManifest('smoke', 42).sourceFixture, 's3mock');

	const config = compose(current);

	assert.deepEqual(config.services.s3a.entrypoint, ['/fixture/minio']);
	assert.equal(config.services.s3a.environment.MINIO_ROOT_PASSWORD_FILE, '/tls/s3-secret');
	assert.equal(parseArgs(['up', '--profile', 'site', '--fixture', 'minio']).fixture, 'minio');
});
