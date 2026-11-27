import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { sha256, signHeaders } from '../../checks/s3s/sigv4';
import { registerLargeChild } from './large-resources';
import { up } from './lifecycle';
import { root } from './model';
import { assertOwnedLabels, assertProcessIdentity } from './ownership';
import { protocolTransport } from './protocol-wire';
import { down, cleanup, inspect } from './resources';
import { identity, readManifest, docker, labels } from './system';

type Input = { runId: string; bucket: string; key: string; access: string; secret: string };

async function run(input: Input) {
	const before = await readManifest(input.runId);

	assert(before.profile === 'site' && before.sourceFixture === 'minio' && before.ports.hydra.length === 2);
	assert(/^[0-9a-f-]{36}$/.test(input.bucket) && /^s10-crash-[0-9a-f-]{36}$/.test(input.key));
	await registerLargeChild(before.runId, 'resources');

	const url = new URL(`/${input.bucket}/${input.key}`, `https://localhost:${before.ports.s3Lb}`);
	const ca = await readFile(join(before.directory, 'private/ca.crt'));
	const get = async () => {
		const result = await protocolTransport(url, ca)('GET', signHeaders({ method: 'GET', url, accessKey: input.access, secretKey: input.secret }));

		assert.equal(result.status, 200);
		assert.equal(sha256(result.body), sha256('previous-crash-object'));

		return sha256(result.body);
	};
	const original = await get();

	await down(before);

	const stopped = await readManifest(before.runId);

	assert.equal(stopped.status, 'stopped');

	const variants: { id: string; pass: boolean; [key: string]: unknown }[] = [];
	const sentinel = Bun.spawn([process.execPath, '-e', 'await Bun.sleep(600000)'], { stdin: 'ignore', stdout: 'ignore', stderr: 'ignore', windowsHide: true });
	const foreignRun = crypto.randomUUID();
	const volume = `hydra-lab-control-${foreignRun}`;

	let created = false;

	try {
		const foreign = await identity(sentinel.pid);

		assert(foreign);
		await assert.rejects(cleanup({ ...stopped, processes: [...stopped.processes, { ...foreign, name: 'coordinator' }] }, true), /cleanup_requires_down/);
		assertProcessIdentity(foreign, (await identity(sentinel.pid))!);
		variants.push({ id: 'T10-CLEAN-04:foreign-pid', pass: true, pid: foreign.pid, startedAt: foreign.startedAt, untouched: true });
		assert.equal(await inspect('volume', volume), undefined);
		await docker(['volume', 'create', ...Object.entries(labels(foreignRun)).flatMap(([key, value]) => ['--label', `${key}=${value}`]), volume]);
		created = true;

		await assert.rejects(
			cleanup({ ...stopped, volumes: [...stopped.volumes, { role: 'negative-control', name: volume }] }, true),
			/ownership_labels_mismatch/,
		);

		assert(await inspect('volume', volume));
		variants.push({ id: 'T10-CLEAN-04:foreign-volume', pass: true, controlRunId: foreignRun, untouched: true });
		await assert.rejects(cleanup({ ...stopped, directory: root }, true), /ownership_directory_mismatch/);
		variants.push({ id: 'T10-CLEAN-04:outside-path', pass: true, untouched: true });

		for (const item of stopped.volumes) assert(await inspect('volume', item.name));
		for (const item of stopped.containers) assert(await inspect('container', item.name));
		for (const item of stopped.networks) assert(await inspect('network', item.name));
	} finally {
		sentinel.kill();
		await sentinel.exited;

		if (created) {
			const current = await inspect('volume', volume);

			assert(current);
			assertOwnedLabels(current.Labels ?? {}, foreignRun);
			await docker(['volume', 'rm', volume]);
			assert.equal(await inspect('volume', volume), undefined);
		}
	}

	const after = await up('site', stopped.seed, stopped.runId, 'minio', { instances: 2 });

	assert.equal(after.installationId, before.installationId);
	assert.equal(after.siteId, before.siteId);
	assert.deepEqual(after.ports, before.ports);
	assert.equal(await get(), original);
	variants.push({ id: 'T10-CLEAN-04:down-preserves', pass: true, sha256: original, portsPreserved: true, siteAndInstallationPreserved: true });

	return { pass: true, variants, ownCleanup: 'verified separately after the complete run; not claimed by down/up' };
}

if (import.meta.main) {
	try {
		const text = await Bun.stdin.text();

		assert(text.length < 16384);
		console.log(JSON.stringify(await run(JSON.parse(text) as Input)));
	} catch {
		console.log(JSON.stringify({ pass: false, reason: 'p10_cleanup_controls_failed' }));
		process.exitCode = 1;
	}
}
