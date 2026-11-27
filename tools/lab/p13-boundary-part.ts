import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { join } from 'node:path';

import { databaseEnvironment } from './database';
import { root } from './model';
import { geoSql } from './p11-client';
import { resumeAutonomous } from './p12-client';
import { control, assertResources } from './resources';
import { readManifest, waitFor } from './system';
import { codeSnapshot } from './test-guard';

const run = process.argv[process.argv.indexOf('--run-id') + 1];

assert.ok(process.argv.includes('--run-id') && run);

const m = await readManifest(run);

assert.equal(m.profile, 'geo');
assert.equal(m.sourceFixture, 'minio');
assert.ok(m.sources.every((s) => new URL(s.origin).hostname === 'localhost'));
await assertResources(m, true);

const source = await codeSnapshot();
const { client, fixture: f } = await resumeAutonomous(m);
const key = 'p13-part-pg-fault-' + crypto.randomUUID() + '.jpg';
const body = Buffer.alloc(6 * 1024 * 1024, 0x73),
	sha = createHash('sha256').update(body).digest('hex');
const create = await client.s3(0, f.pair, f.name, key, 'POST', undefined, '?uploads');
const xml = await create.text();

assert.equal(create.status, 200);

const upload = /<UploadId>([^<]+)<\/UploadId>/.exec(xml)?.[1];

assert.ok(upload);
assert.match(upload, /^[a-f0-9-]{36}$/);

const artifacts = (await Bun.file(join(root, '.local/results', m.runId, 'P13-live-driver-build.jsonl')).text())
	.trim()
	.split(/\r?\n/)
	.map((line) => JSON.parse(line));
const executable = artifacts.find((a) => a.reason === 'compiler-artifact' && a.target.name === 's13_live_driver' && a.executable)?.executable;

assert.ok(executable);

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

const until = async (token: string) => {
	while (!output.includes(token)) {
		const r = await reader.read();

		assert.ok(!r.done, 'driver barrier');
		output += new TextDecoder().decode(r.value);
	}
};
const routes = ['A', 'B'] as const;

let revoked: number | undefined;
let pending: Promise<number> | undefined;

try {
	await until('P13_DRIVER_READY:');

	const stats = (await Promise.all(routes.map((route) => control(m, 'stats', { route })))) as { operations: { part: number } }[];

	await Promise.all(
		routes.map((route, i) =>
			control(m, 'fault', {
				route,
				fault: {
					kind     : 'response-barrier',
					barrier  : 'p13-part-fault-' + i,
					method   : 'PUT',
					path     : `/${m.sources[i]!.bucket}/${key}`,
					queryKey : 'partNumber',
				},
			}),
		),
	);

	pending = client.s3(0, f.pair, f.name, key, 'PUT', body, `?uploadId=${upload}&partNumber=1`).then(async (r) => {
		await r.arrayBuffer();

		return r.status;
	});

	await Promise.all(routes.map((route, i) => control(m, 'barrier/wait', { route, barrier: 'p13-part-fault-' + i })));
	driver.stdin.write('activate\n');
	driver.stdin.end();
	await until('P13_DRIVER_ACTIVE:');
	assert.equal(await driver.exited, 0);

	const slot = Number(
		await geoSql(m, 0, 'SELECT g.slot FROM hydra.projection_state s JOIN hydra.projection_generation g ON g.generation=s.active_generation'),
	);

	assert.ok([1, 2].includes(slot));
	revoked = slot;

	await geoSql(m, 0, 'REVOKE UPDATE ON hydra_projection_1.multipart_part_native,hydra_projection_2.multipart_part_native FROM hydra_runtime');
	await Promise.all(routes.map((route, i) => control(m, 'barrier/release', { route, barrier: 'p13-part-fault-' + i })));
	assert.equal(await pending, 503, 'actual PG part finalize failure');

	assert.equal(
		await geoSql(
			m,
			0,
			`SELECT count(*) FROM hydra.native_aux_receipt r JOIN multipart_part_write w ON w.id=r.subject_id WHERE r.kind='part' AND w.upload_id='${upload}'`,
		),
		'2',
		'raw part results survive',
	);

	assert.equal(
		await geoSql(m, 0, `SELECT count(*) FROM multipart_part WHERE upload_id='${upload}' AND current`),
		'0',
		'raw receipt is not client acceptance',
	);

	await geoSql(m, 0, 'GRANT UPDATE ON hydra_projection_1.multipart_part_native,hydra_projection_2.multipart_part_native TO hydra_runtime');
	revoked = undefined;

	await waitFor(
		async () =>
			(await geoSql(
				m,
				0,
				`SELECT count(*) FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id='${upload}' AND n.state='received'`,
			)) === '2',
		'raw receipt restore',
		30000,
	);

	await geoSql(
		m,
		0,
		`UPDATE multipart_part_write SET lease_until=clock_timestamp()-interval '1 second' WHERE upload_id='${upload}' AND state IN ('receiving','validated')`,
	);

	await waitFor(
		async () =>
			(await geoSql(m, 0, `SELECT count(*) FROM multipart_part_write WHERE upload_id='${upload}' AND state IN ('receiving','validated')`)) === '0',
		'failed client generation reaped',
		30000,
	);

	const retry = await client.s3(0, f.pair, f.name, key, 'PUT', body, `?uploadId=${upload}&partNumber=1`);

	await retry.arrayBuffer();
	assert.equal(retry.status, 200, 'explicit client reupload');

	const etag = retry.headers.get('etag');

	assert.ok(etag);

	const complete = await client.s3(
		0,
		f.pair,
		f.name,
		key,
		'POST',
		`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>${etag}</ETag></Part></CompleteMultipartUpload>`,
		`?uploadId=${upload}`,
	);
	const result = await complete.text();

	assert.equal(complete.status, 200);
	assert.ok(!result.includes('<Error>'));

	const read = await client.s3(0, f.pair, f.name, key);

	assert.equal(read.status, 200);

	assert.equal(
		createHash('sha256')
			.update(new Uint8Array(await read.arrayBuffer()))
			.digest('hex'),
		sha,
	);

	const after = (await Promise.all(routes.map((route) => control(m, 'stats', { route })))) as { operations: { part: number } }[];

	assert.deepEqual(
		after.map((v, i) => v.operations.part - stats[i]!.operations.part),
		[2, 2],
		'one first write and one explicit client reupload, no native replay',
	);

	assert.equal((await codeSnapshot()).digest, source.digest);

	console.log(
		JSON.stringify({
			result          : 'GREEN',
			runId           : m.runId,
			case            : 'native part receipts survive PG failure without automatic acceptance',
			source          : source.digest,
			nativeParts     : [2, 2],
			durableReceipts : 2,
			sha256          : sha,
			driver          : output.match(/P13_DRIVER_(?:READY|ACTIVE):\d+/g),
		}),
	);
} finally {
	if (revoked !== undefined)
		await geoSql(m, 0, 'GRANT UPDATE ON hydra_projection_1.multipart_part_native,hydra_projection_2.multipart_part_native TO hydra_runtime');

	await Promise.all(routes.map((route) => control(m, 'fault/clear', { route })));

	if (driver.exitCode === null) {
		driver.stdin.end();
		driver.kill();
		await driver.exited;
	}

	await pending?.catch(() => undefined);

	const abort = await client.s3(0, f.pair, f.name, key, 'DELETE', undefined, `?uploadId=${upload}`);

	await abort.arrayBuffer();

	const remove = await client.s3(0, f.pair, f.name, key, 'DELETE');

	await remove.arrayBuffer();
}
