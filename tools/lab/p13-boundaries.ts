import assert from 'node:assert/strict';
import { join } from 'node:path';

import { root, type Manifest } from './model';
import { PeerClient } from './p11-client';
import { assertSecretOutputAbsent } from './secret-output';

export async function projectionBoundaries(m: Manifest) {
	const build = Bun.spawn(['cargo', 'test', '-j2', '--locked', '--test', 's13_live_driver', '--no-run', '--message-format=json'], {
		cwd         : root,
		stdout      : 'pipe',
		stderr      : 'pipe',
		windowsHide : true,
		timeout     : 180000,
	});
	const [out, err, code] = await Promise.all([new Response(build.stdout).text(), new Response(build.stderr).text(), build.exited]);

	await Bun.write(join(root, '.local/results', m.runId, 'P13-live-driver-build.jsonl'), out);
	await Bun.write(join(root, '.local/results', m.runId, 'P13-live-driver-build.txt'), err);
	assert.equal(code, 0, 'live cutover driver compiles');

	const proofs: string[] = [];

	for (const name of ['complete', 'create', 'part', 'abort']) {
		const child = Bun.spawn([process.execPath, join(root, `tools/lab/p13-boundary-${name}.ts`), '--run-id', m.runId], {
			cwd         : root,
			stdout      : 'pipe',
			stderr      : 'pipe',
			windowsHide : true,
			timeout     : 180000,
		});
		const [stdout, stderr, exit] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
		const raw = stdout + '\n' + stderr;

		assertSecretOutputAbsent(raw, [...PeerClient.canaries].filter(Boolean));
		await Bun.write(join(root, '.local/results', m.runId, `P13-boundary-${name}.txt`), raw);
		assert.equal(exit, 0, 'P13 boundary ' + name + '; see raw evidence');

		assert(
			stdout.split(/\r?\n/).some((line) => {
				try {
					return JSON.parse(line).result === 'GREEN';
				} catch {
					return false;
				}
			}),
		);

		proofs.push('HTTP:' + name + '_boundary');
	}

	return proofs;
}
