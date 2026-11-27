import { access, lstat, mkdir, open, realpath, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';

import { prepareDataFixture, initializeDataBuckets } from './data-fixture';
import { prepareDatabase } from './database';
import { doctor } from './doctor';
import { compose, newSecrets, preparePki } from './fixtures';
import { caddyGlobalSnapshot } from './isolation';
import { createManifest, labBase, root, type Manifest, type InstanceOptions } from './model';
import { safeRunPath } from './ownership';
import { initializeStandby } from './pg-ha';
import { assertResources, ensureVolumes } from './resources';
import { detached, docker, freePorts, identity, protect, readManifest, saveManifest, waitFor } from './system';

export async function up(
	profile: 'smoke' | 'site' | 'pg-ha' | 'geo' = 'smoke',
	seed = 42,
	run?       : string,
	fixture?   : 's3mock' | 'minio',
	options    : InstanceOptions = {},
	onCreated? : (manifest: Manifest) => void,
): Promise<Manifest> {
	const prerequisites = await doctor();
	const globalBefore = await caddyGlobalSnapshot();

	let manifest: Manifest;

	if (run) {
		manifest = await readManifest(run);

		if (manifest.pgHa?.fenced) throw new Error('pg_ha_fenced_run_cannot_restart_old_writer');

		if (fixture && manifest.sourceFixture !== fixture) throw new Error('fixture_manifest_mismatch');
		if (manifest.profile !== profile) throw new Error('profile_manifest_mismatch');
		if (options.instances !== undefined && manifest.ports.hydra.length !== options.instances) throw new Error('instances_manifest_mismatch');
		if (manifest.status !== 'stopped') throw new Error('restart_requires_down');
		await assertResources(manifest);

		for (const record of manifest.processes) if (await identity(record.pid)) throw new Error('restart_requires_down');
		manifest.processHistory ??= [];

		for (const record of manifest.processes)
			if (!manifest.processHistory.some((p) => p.pid === record.pid && p.startedAt === record.startedAt)) manifest.processHistory.push(record);

		manifest.processes = [];
	} else {
		const local = join(root, '.local');

		if ((await lstat(local)).isSymbolicLink() || resolve(await realpath(local)).toLowerCase() !== local.toLowerCase())
			throw new Error('ownership_reparse_path');

		await mkdir(labBase, { recursive: true });

		try {
			await access(join(labBase, 'active.json'));

			throw new Error('active_run_exists: используйте --run-id после down либо cleanup');
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
		}

		manifest = createManifest(profile, seed, fixture, options);

		await mkdir(manifest.directory);
		await safeRunPath(labBase, manifest.runId);
		await protect(join(manifest.directory, 'private'));
		await saveManifest(manifest);
		onCreated?.(manifest);
		await newSecrets(manifest);
		await preparePki(manifest);
	}

	if (manifest.sourceFixture === 'minio') await prepareDataFixture();

	for (const instance of manifest.ports.hydra) instance.frontS3 ??= 0;
	manifest.ports.pgStandby ??= 0;

	const scalarKeys = Object.keys(manifest.ports).filter((key) => key !== 'hydra') as Exclude<keyof Manifest['ports'], 'hydra'>[];
	const existing = [...scalarKeys.map((key) => manifest.ports[key]), ...manifest.ports.hydra.flatMap((p) => Object.values(p))].filter((port) => port > 0);
	const allocated = await freePorts(scalarKeys.length + manifest.ports.hydra.reduce((n, p) => n + Object.keys(p).length, 0), existing);
	const ports = allocated.slice(existing.length);

	for (const key of scalarKeys) if (!manifest.ports[key]) manifest.ports[key] = ports.shift()!;

	for (const instance of manifest.ports.hydra)
		for (const key of ['s3', 'management', 'peer', 'operations', 'frontS3'] as const) if (!instance[key]) instance[key] = ports.shift()!;

	manifest.sources[0].origin = `https://localhost:${manifest.ports.edgeA}`;
	manifest.sources[1].origin = `https://localhost:${manifest.ports.edgeB}`;
	manifest.status = 'starting';

	await saveManifest(manifest);
	await assertResources(manifest);
	await ensureVolumes(manifest);
	await writeFile(join(manifest.directory, 'compose.json'), JSON.stringify(compose(manifest), null, 2));
	await writeFile(join(manifest.directory, 'doctor.json'), JSON.stringify(prerequisites, null, 2));
	await writeFile(join(manifest.directory, 'caddy-global.before.json'), JSON.stringify(globalBefore, null, 2));

	await docker([
		'compose',
		'--project-name',
		manifest.project,
		'--file',
		join(manifest.directory, 'compose.json'),
		'up',
		'--detach',
		'--no-build',
		'--pull',
		'never',
	]);

	for (const [name, port, bucket] of [
		['A', manifest.ports.s3a, 'local-a'],
		['B', manifest.ports.s3b, 'local-b'],
	] as const)
		await waitFor(
			async () =>
				(
					await fetch(`http://127.0.0.1:${port}${manifest.sourceFixture === 'minio' ? '/minio/health/ready' : `/${bucket}`}`, {
						signal: AbortSignal.timeout(2000),
					})
				).ok,
			`S3 fixture ${name}`,
			120000,
		);

	if (manifest.sourceFixture === 'minio') await initializeDataBuckets(manifest);

	await waitFor(
		async () => {
			try {
				await docker(['exec', `${manifest.project}-pg`, 'pg_isready', '-h', '127.0.0.1', '-p', '5432', '-U', 'hydra_lab', '-d', 'hydra_lab']);

				return true;
			} catch {
				return false;
			}
		},
		'PG',
		60000,
	);

	await prepareDatabase(manifest);

	if (manifest.geo) {
		await waitFor(
			async () => {
				try {
					await docker([
						'exec',
						`${manifest.project}-site-two-pg`,
						'pg_isready',
						'-h',
						'127.0.0.1',
						'-p',
						'5432',
						'-U',
						'hydra_lab',
						'-d',
						'hydra_lab',
					]);

					return true;
				} catch {
					return false;
				}
			},
			'site-two PG',
			60000,
		);

		await prepareDatabase(manifest, 1);
	}

	if (manifest.profile === 'pg-ha') await initializeStandby(manifest);

	const log = await open(join(manifest.directory, 'coordinator.log'), 'a');

	detached(join(root, 'tools/lab/coordinator.ts'), manifest.runId, log.fd);
	await log.close();

	await waitFor(
		async () => {
			const current = await readManifest(manifest.runId);

			return current.status === 'running' || current.status === 'failed';
		},
		'coordinator',
		60000,
	);

	const current = await readManifest(manifest.runId);

	if (current.status !== 'running') throw new Error('coordinator_failed');
	await writeFile(join(labBase, 'active.json'), JSON.stringify({ runId: manifest.runId }));

	const globalAfter = await caddyGlobalSnapshot();

	await writeFile(join(manifest.directory, 'caddy-global.after.json'), JSON.stringify(globalAfter, null, 2));

	if (JSON.stringify(globalBefore) !== JSON.stringify(globalAfter)) throw new Error('caddy_global_write_detected');
	return readManifest(manifest.runId);
}
