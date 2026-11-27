import assert from 'node:assert/strict';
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
const key = 'p13-abort-pg-fault-' + crypto.randomUUID() + '.jpg';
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

	const stats = (await Promise.all(routes.map((route) => control(m, 'stats', { route })))) as { operations: { abort: number } }[];

	await control(m, 'fault', {
		route : 'A',
		fault : { kind: 'response-barrier', barrier: 'p13-abort-fault', method: 'DELETE', path: `/${m.sources[0]!.bucket}/${key}`, queryKey: 'uploadId' },
	});

	pending = client.s3(0, f.pair, f.name, key, 'DELETE', undefined, `?uploadId=${upload}`).then(async (r) => {
		await r.arrayBuffer();

		return r.status;
	});

	await control(m, 'barrier/wait', { route: 'A', barrier: 'p13-abort-fault' });
	driver.stdin.write('activate\n');
	driver.stdin.end();
	await until('P13_DRIVER_ACTIVE:');
	assert.equal(await driver.exited, 0);

	const slot = Number(
		await geoSql(m, 0, 'SELECT g.slot FROM hydra.projection_state s JOIN hydra.projection_generation g ON g.generation=s.active_generation'),
	);

	assert.ok([1, 2].includes(slot));
	revoked = slot;

	await geoSql(m, 0, 'REVOKE UPDATE ON hydra_projection_1.multipart_source,hydra_projection_2.multipart_source FROM hydra_runtime');
	await control(m, 'barrier/release', { route: 'A', barrier: 'p13-abort-fault' });
	assert.equal(await pending, 503, 'actual PG cleanup finalize failure');

	assert.equal(
		await geoSql(
			m,
			0,
			`SELECT count(*) FROM hydra.native_aux_receipt WHERE kind='abort' AND subject_id='${upload}' AND source_id='${f.sources[0]}' AND convert_from(receipt,'UTF8')::jsonb->>'phase'='aborted'`,
		),
		'1',
		'confirmed abort stored before failed projection finalize',
	);

	await geoSql(m, 0, 'GRANT UPDATE ON hydra_projection_1.multipart_source,hydra_projection_2.multipart_source TO hydra_runtime');
	revoked = undefined;

	await waitFor(
		async () => (await geoSql(m, 0, `SELECT state||':'||cleanup_state FROM multipart_upload WHERE logical_upload_id='${upload}'`)) === 'aborted:clean',
		'restored Abort receipt and normal remaining cleanup',
		40000,
	);

	const after = (await Promise.all(routes.map((route) => control(m, 'stats', { route })))) as { operations: { abort: number } }[];

	assert.deepEqual(
		after.map((v, i) => v.operations.abort - stats[i]!.operations.abort),
		[1, 1],
		'no automatic Abort replay after confirmed raw result',
	);

	assert.equal((await codeSnapshot()).digest, source.digest);

	console.log(
		JSON.stringify({
			result       : 'GREEN',
			runId        : m.runId,
			case         : 'confirmed Abort receipt survives cutover and PG failure',
			source       : source.digest,
			nativeAborts : [1, 1],
			cleanup      : 'aborted:clean',
			driver       : output.match(/P13_DRIVER_(?:READY|ACTIVE):\d+/g),
		}),
	);
} finally {
	if (revoked !== undefined) await geoSql(m, 0, 'GRANT UPDATE ON hydra_projection_1.multipart_source,hydra_projection_2.multipart_source TO hydra_runtime');
	await Promise.all(routes.map((route) => control(m, 'fault/clear', { route })));

	if (driver.exitCode === null) {
		driver.stdin.end();
		driver.kill();
		await driver.exited;
	}

	await pending?.catch(() => undefined);
}
