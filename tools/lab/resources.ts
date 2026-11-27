import { readFile, rm, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';

import { secrets } from './fixtures';
import { binaries, labBase, type Manifest } from './model';
import { assertOwnedLabels, assertProcessIdentity, safeRunPath } from './ownership';
import { docker, identity, labelArgs, saveManifest, waitFor } from './system';

type Resource = {
	Name        : string;
	Config?     : { Labels?: Record<string, string> };
	Labels?     : Record<string, string>;
	State?      : { Running: boolean };
	HostConfig? : { PortBindings: Record<string, { HostIp: string }[]> };
	Containers? : Record<string, { Name: string }>;
};

export async function inspect(kind: 'container' | 'volume' | 'network', name: string): Promise<Resource | undefined> {
	const output = await docker(
		kind === 'container'
			? ['ps', '-a', '--format', '{{.Names}}', '--filter', `name=^${name}$`]
			: [kind, 'ls', '--format', '{{.Name}}', '--filter', `name=^${name}$`],
	);

	if (!output.split(/\r?\n/).includes(name)) return undefined;
	return (JSON.parse(await docker([kind, 'inspect', name])) as Resource[])[0];
}

export async function assertResources(manifest: Manifest, processes = true): Promise<void> {
	const directory = await safeRunPath(labBase, manifest.runId, true);

	if (resolve(manifest.directory).toLowerCase() !== resolve(directory).toLowerCase()) throw new Error('ownership_directory_mismatch');

	for (const volume of manifest.volumes) {
		const value = await inspect('volume', volume.name);

		if (value) assertOwnedLabels(value.Labels ?? {}, manifest.runId);
	}

	for (const container of manifest.containers) {
		const value = await inspect('container', container.name);

		if (value) {
			assertOwnedLabels(value.Config?.Labels ?? {}, manifest.runId);

			for (const bindings of Object.values(value.HostConfig?.PortBindings ?? {}))
				if (bindings?.some((binding) => binding.HostIp !== '127.0.0.1')) throw new Error('ownership_nonloopback_port');
		}
	}

	for (const network of manifest.networks) {
		const value = await inspect('network', network.name);

		if (value) {
			const labels = value.Labels ?? {};

			if (labels['s3-hydra.lab.owner']) assertOwnedLabels(labels, manifest.runId);
			else if (labels['com.docker.compose.project'] !== manifest.project || labels['com.docker.compose.network'] !== 'default')
				throw new Error('ownership_network_mismatch');

			for (const member of Object.values(value.Containers ?? {}))
				if (!manifest.containers.some((container) => container.name === member.Name)) throw new Error('ownership_network_foreign_member');
		}
	}

	if (!processes) return;
	for (const record of manifest.processes) {
		const expected =
			record.name === 'coordinator'
				? process.execPath
				: record.name.startsWith('hydra-')
					? binaries.hydra
					: record.name === 'caddy'
						? binaries.caddy
						: record.name === 'toxiproxy'
							? binaries.toxiproxy
							: undefined;

		const allowed = record.name.startsWith('hydra-') ? [binaries.hydra, binaries.hydraRelease] : [expected];

		if (!allowed.some((path) => path && resolve(path).toLowerCase() === resolve(record.executable).toLowerCase()))
			throw new Error('ownership_executable_mismatch');

		const actual = await identity(record.pid);

		if (actual) assertProcessIdentity(record, actual);
	}
}

export async function control(manifest: Manifest, action: string, body: unknown = {}): Promise<unknown> {
	const token = (await secrets(manifest)).controlToken;
	const response = await fetch(`http://127.0.0.1:${manifest.ports.control}/${action}`, {
		method  : 'POST',
		headers : { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
		body    : JSON.stringify(body),
		signal  : AbortSignal.timeout(20000),
	});

	if (!response.ok) throw new Error(`control_failed: ${action} (${response.status})`);
	return response.json();
}

export async function ensureVolumes(manifest: Manifest): Promise<void> {
	for (const volume of manifest.volumes) {
		const value = await inspect('volume', volume.name);

		if (value) assertOwnedLabels(value.Labels ?? {}, manifest.runId);
		else await docker(['volume', 'create', ...labelArgs(manifest.runId), volume.name]);
	}
}

export async function down(manifest: Manifest): Promise<void> {
	await assertResources(manifest);

	const coordinator = manifest.processes.find((p) => p.name === 'coordinator');

	if (coordinator && (await identity(coordinator.pid))) {
		await control(manifest, 'shutdown');
		await waitFor(async () => !(await identity(coordinator.pid)), 'coordinator shutdown', 30000);
	} else {
		for (const child of manifest.processes.filter((p) => p.name !== 'coordinator'))
			if (await identity(child.pid)) throw new Error('coordinator_missing_owned_process_alive');
	}

	for (const child of manifest.processes.filter((p) => p.name !== 'coordinator')) {
		const actual = await identity(child.pid);

		if (actual) {
			assertProcessIdentity(child, actual);

			throw new Error(`shutdown_child_alive: ${child.name}`);
		}
	}

	for (const container of manifest.containers) {
		const value = await inspect('container', container.name);

		if (value?.State?.Running) await docker(['stop', '--time', '15', container.name]);
	}

	const latest: Manifest = JSON.parse(await readFile(join(manifest.directory, 'manifest.json'), 'utf8'));
	latest.status = 'stopped';

	await saveManifest(latest);
}

export async function cleanup(manifest: Manifest, apply: boolean): Promise<unknown> {
	await assertResources(manifest);

	for (const record of manifest.processes) if (await identity(record.pid)) throw new Error('cleanup_requires_down');
	for (const container of manifest.containers) if ((await inspect('container', container.name))?.State?.Running) throw new Error('cleanup_requires_down');

	const plan = {
		runId: manifest.runId,
		apply,
		containers : manifest.containers.map((c) => c.name),
		volumes    : manifest.volumes.map((v) => v.name),
		networks   : manifest.networks.map((n) => n.name),
		directory  : manifest.directory,
	};

	if (!apply) return plan;
	for (const container of manifest.containers) if (await inspect('container', container.name)) await docker(['rm', container.name]);
	for (const network of manifest.networks) if (await inspect('network', network.name)) await docker(['network', 'rm', network.name]);
	for (const volume of manifest.volumes) if (await inspect('volume', volume.name)) await docker(['volume', 'rm', volume.name]);

	const directory = await safeRunPath(labBase, manifest.runId, true);

	await rm(directory, { recursive: true });

	const active = join(labBase, 'active.json');

	try {
		if (JSON.parse(await readFile(active, 'utf8')).runId === manifest.runId) await rm(active);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
	}

	return { ...plan, cleaned: true };
}
