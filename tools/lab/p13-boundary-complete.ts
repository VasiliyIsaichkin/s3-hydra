import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { join } from 'node:path';

import { databaseEnvironment } from './database';
import { root } from './model';
import { resumeAutonomous } from './p12-client';
import { control, assertResources } from './resources';
import { readManifest } from './system';
import { codeSnapshot } from './test-guard';

const run = process.argv[process.argv.indexOf('--run-id') + 1];

assert.ok(process.argv.includes('--run-id') && run);

const m = await readManifest(run);

assert.equal(m.profile, 'geo');
assert.equal(m.sourceFixture, 'minio');
assert.ok(m.sources.every((s) => new URL(s.origin).hostname === 'localhost'));
await assertResources(m, true);

const before = await codeSnapshot();
const { client, fixture: f } = await resumeAutonomous(m);
const key = 'p13-live-complete-' + crypto.randomUUID() + '.jpg';
const payload = Buffer.alloc(6 * 1024 * 1024);

for (let i = 0; i < payload.length; i++) payload[i] = (i * 31 + (i >>> 16)) & 255;

const expected = createHash('sha256').update(payload).digest('hex');
const create = await client.s3(0, f.pair, f.name, key, 'POST', undefined, '?uploads');
const createXml = await create.text();

assert.equal(create.status, 200, 'Create');

const upload = /\<UploadId\>([^<]+)\<\/UploadId\>/.exec(createXml)?.[1];

assert.ok(upload);

const etags = await Promise.all(
	[
		[0, 5 * 1024 * 1024],
		[5 * 1024 * 1024, payload.length],
	].map(async ([a, b], index) => {
		const response = await client.s3(
			0,
			f.pair,
			f.name,
			key,
			'PUT',
			payload.subarray(a, b),
			`?uploadId=${encodeURIComponent(upload)}&partNumber=${index + 1}`,
		);

		await response.arrayBuffer();
		assert.equal(response.status, 200, 'part');

		return response.headers.get('etag')!;
	}),
);
const artifacts = (await Bun.file(join(root, '.local/results', m.runId, 'P13-live-driver-build.jsonl')).text())
	.trim()
	.split(/\r?\n/)
	.map((line) => JSON.parse(line));
const executable = artifacts.find((a) => a.reason === 'compiler-artifact' && a.target.name === 's13_live_driver' && a.executable)?.executable;

assert.ok(executable, 'compiled driver');

const driver = Bun.spawn([executable, '--ignored', '--exact', 'p13_live_projection_cutover_driver', '--nocapture'], {
	cwd         : root,
	windowsHide : true,
	timeout     : 120000,
	env         : { ...process.env, ...(await databaseEnvironment(m)), HYDRA_P13_DRIVER_RUN: m.runId },
	stdin       : 'pipe',
	stdout      : 'pipe',
	stderr      : 'pipe',
});
const reader = driver.stdout.getReader();

let output = '';
let pending: Promise<string> | undefined;

const readUntil = async (token: string) => {
	while (!output.includes(token)) {
		const r = await reader.read();

		assert.ok(!r.done, 'driver exited before barrier');
		output += new TextDecoder().decode(r.value);
	}
};
const routes = ['A', 'B'] as const;

try {
	await readUntil('P13_DRIVER_READY:');

	const statsBefore = (await Promise.all(routes.map((route) => control(m, 'stats', { route })))) as { operations: { complete: number } }[];

	await Promise.all(
		routes.map((route, i) =>
			control(m, 'fault', {
				route,
				fault: {
					kind     : 'response-barrier',
					barrier  : 'p13-complete-' + i,
					method   : 'POST',
					path     : `/${m.sources[i]!.bucket}/${key}`,
					queryKey : 'uploadId',
				},
			}),
		),
	);

	const body =
		'<CompleteMultipartUpload>' +
		etags.map((etag, i) => `<Part><PartNumber>${i + 1}</PartNumber><ETag>${etag}</ETag></Part>`).join('') +
		'</CompleteMultipartUpload>';

	let received = false;

	pending = client.s3(0, f.pair, f.name, key, 'POST', body, `?uploadId=${encodeURIComponent(upload)}`).then(async (r) => {
		received = true;

		const xml = await r.text();

		assert.equal(r.status, 200, 'Complete');
		assert.ok(!xml.includes('<Error>'), 'Complete XML');

		return xml;
	});

	await Promise.all(routes.map((route, i) => control(m, 'barrier/wait', { route, barrier: 'p13-complete-' + i })));
	assert.equal(received, false, 'native results still held');
	driver.stdin.write('activate\n');
	driver.stdin.end();
	await readUntil('P13_DRIVER_ACTIVE:');
	assert.equal(await driver.exited, 0, 'cutover driver');
	await Promise.all(routes.map((route, i) => control(m, 'barrier/release', { route, barrier: 'p13-complete-' + i })));
	await pending;

	const read = await client.s3(0, f.pair, f.name, key);

	assert.equal(read.status, 200, 'GET after cutover');

	assert.equal(
		createHash('sha256')
			.update(new Uint8Array(await read.arrayBuffer()))
			.digest('hex'),
		expected,
		'independent payload oracle',
	);

	const statsAfter = (await Promise.all(routes.map((route) => control(m, 'stats', { route })))) as { operations: { complete: number } }[];

	assert.deepEqual(
		statsAfter.map((a, i) => a.operations.complete - statsBefore[i]!.operations.complete),
		[1, 1],
		'one native Complete per source',
	);

	const after = await codeSnapshot();

	assert.equal(after.digest, before.digest, 'source stability');

	console.log(
		JSON.stringify({
			runId           : m.runId,
			case            : 'client Complete across projection cutover',
			source          : before.digest,
			expectedSha256  : expected,
			bytes           : payload.length,
			nativeCompletes : [1, 1],
			result          : 'GREEN',
			driver          : output.match(/P13_DRIVER_(?:READY|ACTIVE):\d+/g),
		}),
	);
} finally {
	await Promise.all(routes.map((route) => control(m, 'fault/clear', { route })));

	if (driver.exitCode === null) {
		driver.stdin.end();
		driver.kill();
		await driver.exited;
	}

	await pending?.catch(() => undefined);

	const remove = await client.s3(0, f.pair, f.name, key, 'DELETE');

	await remove.arrayBuffer();
}
