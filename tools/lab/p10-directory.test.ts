import { expect, test } from 'bun:test';
import { mkdir, rmdir } from 'node:fs/promises';
import { join } from 'node:path';

import { createManifest, labBase, root } from './model';
import { assertResources } from './resources';

test('cleanup validation refuses a supplied directory outside the exact owned run', async () => {
	const manifest = { ...createManifest('smoke', 10180), volumes: [], containers: [], networks: [], processes: [] };

	await mkdir(manifest.directory);

	try {
		await assertResources(manifest);

		for (const directory of [root, join(labBase, '..'), join(labBase, crypto.randomUUID())])
			await expect(assertResources({ ...manifest, directory })).rejects.toThrow('ownership_directory_mismatch');
	} finally {
		await rmdir(manifest.directory);
	}
});
