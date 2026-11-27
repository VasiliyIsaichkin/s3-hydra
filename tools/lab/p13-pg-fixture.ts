import assert from 'node:assert/strict';
import { open } from 'node:fs/promises';
import { join } from 'node:path';

import { prepareDatabase, databaseEnvironment } from './database';
import { compose } from './fixtures';
import { root, binaries, hydraConfig, type Manifest } from './model';
import { assertResources, control, inspect } from './resources';
import { command, detached, docker, identity, labelArgs, readManifest, saveManifest, waitFor } from './system';

/** Offline CLI setup uses the same owned TLS PG directly while Toxiproxy is stopped. */
export async function recoveryMetadata(m: Manifest, index: 0 | 2, action: 'migrate' | 'join-peer' | 'recover-s3', args: string[] = []) {
	await assertResources(m, false);

	const file = join(m.directory, index === 0 ? 'migration.json' : 'migration-2.json');

	await Bun.write(file, JSON.stringify(hydraConfig(m, index), null, 2));

	const env = await databaseEnvironment(m, index),
		from = index === 0 ? m.ports.tcpPg : m.ports.tcpPgTwo,
		to = index === 0 ? m.ports.pg : m.ports.pgStandby;

	for (const key of ['HYDRA_LAB_PG_DSN', 'HYDRA_LAB_MIGRATION_DSN']) env[key] = env[key]!.replace(`port=${from} `, `port=${to} `);
	await command([binaries.hydra, action, '--config', file, ...args], { env });
}

/** Stops only owned processes. Docker S3 data remains in its original volumes. */
export async function stopRecoveryCoordinator(m: Manifest) {
	await assertResources(m, true);

	const record = m.processes.find((p) => p.name === 'coordinator');

	assert.ok(record);
	await control(m, 'shutdown');
	await waitFor(async () => !(await identity(record.pid)), 'owned recovery coordinator exit', 20000);

	return readManifest(m.runId);
}

/** Destructive by design: only explicitly named owned PG volumes, never S3/TLS. */
export async function replacePgVolumes(m: Manifest, roles: ('pg' | 'site-two-pg')[]) {
	assert.equal(m.profile, 'geo');
	assert.equal(m.sourceFixture, 'minio');
	assert.equal(new Set(roles).size, roles.length);
	assert.ok(roles.length > 0);
	await assertResources(m, true);

	for (const p of m.processes) assert.ok(!(await identity(p.pid)), 'all owned processes must be stopped before replacing PG');

	const selected = [];

	for (const role of roles) {
		assert.ok(['pg', 'site-two-pg'].includes(role));

		const volume = m.volumes.find((v) => v.role === role),
			container = m.containers.find((c) => c.role === role);

		assert.ok(volume && container);

		const mounts = JSON.parse(await docker(['inspect', container.name, '--format', '{{json .Mounts}}'])) as { Name?: string; Destination: string }[];

		assert.ok(mounts.some((v) => v.Name === volume.name && v.Destination === '/var/lib/postgresql'));

		const users = (await docker(['ps', '-a', '--filter', `volume=${volume.name}`, '--format', '{{.Names}}'])).split(/\r?\n/).filter(Boolean);

		assert.deepEqual(users, [container.name], 'a foreign member must prevent any PG deletion');
		selected.push({ volume, container, id: await docker(['inspect', container.name, '--format', '{{.Id}}']) });
	}

	const generation = m.volumes.filter((v) => v.role.startsWith('retired-')).length + 1;
	m.schemaVersion = 3;

	const evidence = {
		runId        : m.runId,
		installation : m.installationId,
		sites        : m.geo!.sites.map((s) => s.id),
		generation,
		retired : selected.map((x) => ({ role: x.volume.role, volume: x.volume.name, container: x.container.name, id: x.id })),
		removed : false,
	};
	const path = join(root, '.local/results', m.runId, `P13-pg-retirement-${generation}.json`);

	await Bun.write(path, JSON.stringify(evidence, null, 2));

	for (const { volume, container } of selected) {
		const role = volume.role;

		await docker(['stop', '--time', '15', container.name]);
		await docker(['rm', container.name]);
		await docker(['volume', 'rm', volume.name]);
		assert.equal(await inspect('volume', volume.name), undefined);
		volume.role = `retired-${role}-${generation}`;

		const next = { role, name: `${m.project}-${role}-g${generation}` };

		m.volumes.push(next);
		await saveManifest(m);
		await docker(['volume', 'create', ...labelArgs(m.runId), next.name]);
	}

	evidence.removed = true;

	await Bun.write(path, JSON.stringify(evidence, null, 2));

	return m;
}

export async function startRecoveryDatabases(m: Manifest, roles: ('pg' | 'site-two-pg')[]) {
	const file = join(m.directory, 'compose.recovery.json');

	await Bun.write(file, JSON.stringify(compose({ ...m, volumes: m.volumes.filter((v) => !v.role.startsWith('retired-')) }), null, 2));

	await docker([
		'compose',
		'--project-name',
		m.project,
		'--file',
		file,
		'up',
		'--detach',
		'--no-build',
		'--pull',
		'never',
		...roles.map((r) => (r === 'pg' ? 'pg' : 'siteTwo')),
	]);

	for (const role of roles) {
		await waitFor(
			async () => {
				try {
					await docker(['exec', `${m.project}-${role}`, 'pg_isready', '-h', '127.0.0.1', '-U', 'hydra_lab', '-d', 'hydra_lab']);

					return true;
				} catch {
					return false;
				}
			},
			`fresh owned ${role}`,
			60000,
		);

		await prepareDatabase(m, role === 'pg' ? 0 : 1);
	}
}

export async function startRecoveryCoordinator(m: Manifest) {
	m.status = 'created';

	await saveManifest(m);

	const log = await open(join(m.directory, 'coordinator.log'), 'a');

	detached(join(root, 'tools/lab/coordinator.ts'), m.runId, log.fd);
	await log.close();
	await waitFor(async () => ['running', 'failed'].includes((await readManifest(m.runId)).status), 'recovery coordinator', 60000);

	const current = await readManifest(m.runId);

	assert.equal(current.status, 'running');

	return current;
}
