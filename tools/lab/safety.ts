import { strict as assert } from 'node:assert';
import { mkdir, readFile, rm, rmdir, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { root, type Manifest } from './model';
import { cleanup, inspect } from './resources';
import { docker, identity } from './system';

export async function safetyCanaries(manifest: Manifest) {
	const canary = `hydra-lab-canary-${manifest.runId}`;
	const outside = join(root, '.local/results', manifest.runId, 'foreign-canary');
	const junction = join(manifest.directory, 'external-canary');

	await mkdir(outside, { recursive: true });
	await writeFile(join(outside, 'marker'), canary);
	await docker(['volume', 'create', '--label', `s3-hydra.lab.canary=${manifest.runId}`, '--label', 's3-hydra.lab.owner=foreign-canary', canary]);

	try {
		const altered = { ...manifest, volumes: [{ role: 'foreign-canary', name: canary }] };

		await assert.rejects(cleanup(altered, true), /ownership/);
		assert.equal((await inspect('volume', canary))?.Labels?.['s3-hydra.lab.canary'], manifest.runId);

		const current = (await identity(process.pid))!;

		await assert.rejects(
			cleanup(
				{ ...manifest, processes: [{ ...current, executable: manifest.processes.find((p) => p.name === 'hydra-0')!.executable, name: 'hydra-0' }] },
				true,
			),
			/ownership/,
		);

		assert(await identity(process.pid));
		await symlink(outside, junction, 'junction');

		try {
			await assert.rejects(cleanup(manifest, true), /ownership/);
		} finally {
			await rm(junction);
		}

		assert.equal(await readFile(join(outside, 'marker'), 'utf8'), canary);

		for (const volume of manifest.volumes) assert(await inspect('volume', volume.name));
		return { foreignVolumeRefused: true, foreignPidRefused: true, externalJunctionRefused: true, foreignMarkerPreserved: true };
	} finally {
		const volume = await inspect('volume', canary);

		if (volume?.Labels?.['s3-hydra.lab.canary'] !== manifest.runId) throw new Error('ownership_canary_changed');
		await docker(['volume', 'rm', canary]);
		await rm(join(outside, 'marker'));
		await rmdir(outside);
	}
}
