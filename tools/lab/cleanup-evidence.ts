import { copyFile, mkdir, writeFile, readFile, access } from 'node:fs/promises';
import { join } from 'node:path';

import { secrets } from './fixtures';
import { stopLargeChildren } from './large-resources';
import { root, type Manifest } from './model';
import { cleanup, down, inspect } from './resources';
import { identities, readManifest } from './system';

export async function cleanupEvidence(input: Manifest, extraCanaries: readonly string[] = []) {
	await stopLargeChildren(input);
	await down(await readManifest(input.runId));

	const manifest = await readManifest(input.runId);
	const directory = join(root, '.local/results', manifest.runId);

	await mkdir(directory, { recursive: true });
	await copyFile(join(manifest.directory, 'manifest.json'), join(directory, 'manifest.final.json'));

	const values = await secrets(manifest);
	const canaries = [
		values.pgPassword,
		values.replicationPassword,
		values.runtimePassword,
		values.migrationPassword,
		values.controlToken,
		values.s3Access,
		values.s3Secret,
		...Object.values(values.keyring.keys),
		...extraCanaries,
	].filter(Boolean) as string[];

	for (const name of [
		'doctor.json',
		'caddy-global.before.json',
		'caddy-global.after.json',
		'caddy.log',
		'coordinator.log',
		'owned-version-buckets.json',
		'native-create-receipts.json',
		...manifest.ports.hydra.map((_, i) => `hydra-${i}.log`),
	]) {
		try {
			const bytes = await readFile(join(manifest.directory, name));

			if (canaries.some((v) => bytes.includes(v))) throw new Error('cleanup_evidence_secret_leak');
			await copyFile(join(manifest.directory, name), join(directory, name));
		} catch (e) {
			if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e;
		}
	}

	const dryRun = await cleanup(manifest, false);

	await writeFile(join(directory, 'cleanup-plan.json'), JSON.stringify(dryRun, null, 2));

	const result = await cleanup(manifest, true);

	await writeFile(join(directory, 'cleanup-actions.json'), JSON.stringify(result, null, 2));

	return verifyCleanupAbsence(manifest, result);
}

export async function verifyCleanupAbsence(manifest: Manifest, result: unknown) {
	const directory = join(root, '.local/results', manifest.runId);
	const history = manifest.processHistory ?? manifest.processes;
	const currentProcesses = await identities(history.map((p) => p.pid));
	const processAbsence = history.map((record) => {
		const current = currentProcesses.get(record.pid);

		return {
			pid       : record.pid,
			startedAt : record.startedAt,
			name      : record.name,
			gone:
				!current ||
				Boolean(current.startedAt && current.startedAt !== record.startedAt) ||
				Boolean(current.executable && current.executable.toLowerCase() !== record.executable.toLowerCase()),
		};
	});
	const processesGone = processAbsence.every((p) => p.gone);
	const containersGone = (await Promise.all(manifest.containers.map((r) => inspect('container', r.name)))).every((r) => !r);
	const volumesGone = (await Promise.all(manifest.volumes.map((r) => inspect('volume', r.name)))).every((r) => !r);
	const networksGone = (await Promise.all(manifest.networks.map((r) => inspect('network', r.name)))).every((r) => !r);
	const pathGone = await access(manifest.directory).then(
		() => false,
		(e) => {
			if (e.code === 'ENOENT') return true;
			throw e;
		},
	);
	const proof = {
		result,
		processesGone,
		processAbsence,
		containersGone,
		volumesGone,
		networksGone,
		pathGone,
		verified: processesGone && containersGone && volumesGone && networksGone && pathGone,
	};

	await writeFile(join(directory, 'cleanup.json'), JSON.stringify(proof, null, 2));

	if (!proof.verified) throw new Error('cleanup_absence_unproved');
	return proof;
}
