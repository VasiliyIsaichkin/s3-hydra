import { spawn } from 'node:child_process';
import { randomInt } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { join } from 'node:path';

import { atomicWrite } from './atomic';
import { manifestVolumesValid } from './manifest-volumes';
import { dockerContext, labBase, owner, root, type Identity, type Manifest } from './model';
import { safeRunPath } from './ownership';

export async function command(argv: string[], options: { input?: string; env?: NodeJS.ProcessEnv } = {}): Promise<string> {
	const child = Bun.spawn(argv, {
		cwd         : root,
		env         : { ...process.env, ...options.env },
		stdin       : options.input === undefined ? 'ignore' : new Blob([options.input]),
		stdout      : 'pipe',
		stderr      : 'pipe',
		windowsHide : true,
		timeout     : 180000,
	});
	const [out, _error, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

	if (code !== 0) throw new Error(`command_failed: ${argv[0]} (${code})`);
	return out.trim();
}

export const docker = (args: string[], options?: Parameters<typeof command>[1]) => command(['docker', '--context', dockerContext, ...args], options);
export const labels = (run: string) => ({ 's3-hydra.lab.owner': owner, 's3-hydra.lab.run': run });
export const labelArgs = (run: string) => Object.entries(labels(run)).flatMap(([key, value]) => ['--label', `${key}=${value}`]);

export async function identity(pid: number): Promise<Identity | undefined> {
	if (!Number.isSafeInteger(pid) || pid < 1) throw new Error('ownership_invalid_pid');

	const result = await command([
		'powershell.exe',
		'-NoLogo',
		'-NoProfile',
		'-NonInteractive',
		'-Command',
		`$p=Get-Process -Id ${pid} -ErrorAction SilentlyContinue; if($null -eq $p){'null'}else{[pscustomobject]@{pid=$p.Id;startedAt=$p.StartTime.ToUniversalTime().ToString('O');executable=$p.Path}|ConvertTo-Json -Compress}`,
	]);
	const record: Identity | null = JSON.parse(result);

	if (record === null) return undefined;
	if (!record.executable || !record.startedAt) throw new Error('process_identity_unavailable');
	return record;
}

export type ProcessObservation = { pid: number; startedAt: string | null; executable: string | null };

/** Read-only, bounded native snapshots; never launch one PowerShell per historical PID. */
export async function identities(pids: readonly number[]): Promise<Map<number, ProcessObservation>> {
	if (pids.some((pid) => !Number.isSafeInteger(pid) || pid < 1 || pid > 2147483647)) throw new Error('ownership_invalid_pid');

	const unique = [...new Set(pids)];
	const records = new Map<number, ProcessObservation>();

	for (let start = 0; start < unique.length; start += 512) {
		const batch = unique.slice(start, start + 512);
		const result = await command([
			'powershell.exe',
			'-NoLogo',
			'-NoProfile',
			'-NonInteractive',
			'-Command',
			`@(Get-Process -Id ${batch.join(',')} -ErrorAction SilentlyContinue | ForEach-Object { $stamp=$null; $path=$null; try{$stamp=$_.StartTime.ToUniversalTime().ToString('O')}catch{}; try{$path=$_.Path}catch{}; [pscustomobject]@{pid=$_.Id;startedAt=$stamp;executable=$path} }) | ConvertTo-Json -Compress`,
		]);
		const values = result ? (JSON.parse(result) as ProcessObservation | ProcessObservation[]) : [];

		for (const record of Array.isArray(values) ? values : [values]) {
			if (!batch.includes(record.pid)) throw new Error('process_snapshot_unexpected_pid');
			records.set(record.pid, record);
		}
	}

	return records;
}

export async function freePorts(count: number, preserved: readonly number[] = []): Promise<number[]> {
	if (
		!Number.isSafeInteger(count) ||
		count < 0 ||
		preserved.length > count ||
		new Set(preserved).size !== preserved.length ||
		preserved.some((p) => !Number.isSafeInteger(p) || p < 1 || p > 65535)
	)
		throw new Error('ports_invalid');

	const held = [];

	try {
		for (const port of preserved) {
			const server = createServer();

			await new Promise<void>((resolve, reject) => {
				server.once('error', reject);
				server.listen({ port, host: '127.0.0.1', exclusive: true }, resolve);
			});

			held.push(server);
		}

		// bind(0) picks a client ephemeral port. While Hydra is stopped for an
		// MSVC build, another application can consume it as an outbound socket.
		for (let attempt = 0; held.length < count && attempt < count * 64; attempt++) {
			const server = createServer();

			try {
				await new Promise<void>((resolve, reject) => {
					server.once('error', reject);
					server.listen({ port: randomInt(20000, 30000), host: '127.0.0.1', exclusive: true }, resolve);
				});
			} catch (error) {
				server.close();

				if (['EADDRINUSE', 'EACCES'].includes((error as NodeJS.ErrnoException).code ?? '')) continue;
				throw error;
			}

			held.push(server);
		}

		if (held.length !== count) throw new Error('ports_unavailable');

		return held.map((server) => {
			const value = server.address();

			if (!value || typeof value === 'string') throw new Error('ports_unavailable');
			return value.port;
		});
	} finally {
		for (const server of held) await new Promise<void>((resolve) => server.close(() => resolve()));
	}
}

export async function waitFor(check: () => Promise<boolean>, label: string, timeout = 60000): Promise<void> {
	const start = Date.now();

	while (Date.now() - start < timeout) {
		try {
			if (await check()) return;
		} catch {
			/* Готовность ещё не достигнута. */
		}

		await Bun.sleep(100);
	}

	throw new Error(`readiness_timeout: ${label}`);
}

export async function saveManifest(manifest: Manifest): Promise<void> {
	await safeRunPath(labBase, manifest.runId);

	const file = join(manifest.directory, 'manifest.json');

	await atomicWrite(file, JSON.stringify(manifest, null, 2) + '\n');
}

export async function readManifest(run?: string): Promise<Manifest> {
	const runId = run ?? (JSON.parse(await readFile(join(labBase, 'active.json'), 'utf8')).runId as string);
	const directory = await safeRunPath(labBase, runId, true);
	const value: Manifest = JSON.parse(await readFile(join(directory, 'manifest.json'), 'utf8'));
	const expected = `hydra-lab-${runId}`;
	// Совместимость с первым изолированным P01 run: default network уже создан Compose.
	value.networks ??= [{ name: `${expected}_default` }];
	// Forward-compatible P05 listener; older owned manifests predate the S3 LB.
	value.ports.s3Lb ??= 0;
	value.ports.edgeA ??= 0;
	value.ports.edgeB ??= 0;
	value.sourceFixture ??= 's3mock';

	if (!['s3mock', 'minio'].includes(value.sourceFixture)) throw new Error('ownership_fixture_invalid');

	const pgHa = value.profile === 'pg-ha';
	const geo = value.profile === 'geo';
	const volumeRoles = ['pg', 's3a', 's3b', 'tls', ...(pgHa ? ['pg-standby'] : []), ...(geo ? ['site-two-pg'] : [])];
	const containerRoles = ['pg', 's3a', 's3b', ...(pgHa ? ['pg-standby', 'pg-basebackup'] : []), ...(geo ? ['site-two-pg'] : [])];

	if (
		value.owner !== owner ||
		value.runId !== runId ||
		value.directory !== directory ||
		value.project !== expected ||
		value.dockerContext !== dockerContext ||
		!['smoke', 'site', 'pg-ha', 'geo'].includes(value.profile) ||
		(geo &&
			(![2, 3].includes(value.schemaVersion) ||
				!value.geo ||
				value.geo.sites.length !== 2 ||
				value.geo.primarySiteId !== value.siteId ||
				value.geo.sites[0].id !== value.siteId ||
				value.geo.sites[1].id === value.siteId ||
				value.ports.hydra.length !== 4 ||
				value.geo.sites.some(
					(s, i) =>
						s.name !== `site-${i === 0 ? 'one' : 'two'}` ||
						s.containerRole !== (i === 0 ? 'pg' : 'site-two-pg') ||
						s.firstInstance !== i * 2 ||
						!/^[0-9a-f-]{36}$/.test(s.id),
				))) ||
		(pgHa &&
			(!value.pgHa ||
				!['sync', 'async'].includes(value.pgHa.mode) ||
				!['primary', 'standby'].includes(value.pgHa.writer) ||
				!Number.isSafeInteger(value.pgHa.term) ||
				value.pgHa.term < 0 ||
				typeof value.pgHa.fenced !== 'boolean' ||
				typeof value.pgHa.initialized !== 'boolean')) ||
		!manifestVolumesValid(value, volumeRoles) ||
		JSON.stringify(value.containers) !== JSON.stringify(containerRoles.map((role) => ({ role, name: `${expected}-${role}` }))) ||
		JSON.stringify(value.networks) !== JSON.stringify([{ name: `${expected}_default` }])
	)
		throw new Error('ownership_manifest_mismatch');

	return value;
}

export async function protect(directory: string): Promise<void> {
	await mkdir(directory, { recursive: true, mode: 0o700 });

	const sid = await command([
		'powershell.exe',
		'-NoProfile',
		'-NonInteractive',
		'-Command',
		'[System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value',
	]);

	if (!/^S-1-[0-9-]+$/.test(sid)) throw new Error('acl_identity_invalid');
	await command(['icacls.exe', directory, '/inheritance:r', '/grant:r', `*${sid}:(OI)(CI)F`, '/grant:r', '*S-1-5-18:(OI)(CI)F']);
}

export function detached(script: string, run: string, log: number): void {
	const child = spawn(process.execPath, [script, '--run-id', run], {
		cwd         : root,
		detached    : true,
		windowsHide : true,
		stdio       : ['ignore', log, log],
		env         : process.env,
	});

	child.unref();
}
