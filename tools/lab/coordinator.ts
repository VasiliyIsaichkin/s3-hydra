import { spawn, type ChildProcess } from 'node:child_process';
import { open, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { atomicWrite } from './atomic';
import { databaseEnvironment, migrateDatabase } from './database';
import { caddyConfig, secrets } from './fixtures';
import { geoRoute, geoPg } from './geo-routes';
import { binaries, hydraConfig, type Manifest, type ProcessRecord } from './model';
import { pgCommitGate } from './pg-control';
import { pgHaControl } from './pg-ha';
import { readinessProbe } from './readiness-probe';
import { SemanticProxy, type Fault } from './semantic';
import { hasExited, stopOwnedChild, stopOwnedChildren } from './shutdown';
import { identity, readManifest, saveManifest, waitFor, command } from './system';
import type { MetadataConfiguration } from './metadata-fixture';

export async function coordinate(manifest: Manifest): Promise<void> {
	const privateValues = await secrets(manifest);
	const children = new Map<string, ChildProcess>();
	const receiptRecords = new Map<string, readonly import('./native-create-receipts').CreateReceipt[]>();
	const proxies = [manifest.ports.s3a, manifest.ports.s3b].map(
		(port, index) =>
			new SemanticProxy(`http://127.0.0.1:${port}`, {
				fixtureKeys     : { accessKey: privateValues.s3Access!, secretKey: privateValues.s3Secret! },
				persistReceipts : async (entries) => {
					receiptRecords.set(index === 0 ? 'A' : 'B', entries);

					await atomicWrite(
						join(manifest.directory, 'native-create-receipts.json'),
						JSON.stringify(
							[...receiptRecords].flatMap(([route, items]) => items.map((item) => ({ route, ...item }))),
							null,
							2,
						),
					);
				},
			}),
	);
	const fronts = manifest.ports.hydra.map((p) => new SemanticProxy(`http://127.0.0.1:${p.s3}`));
	manifest.processes = [{ ...(await identity(process.pid))!, name: 'coordinator' }];
	manifest.processHistory ??= [];

	manifest.processHistory.push(manifest.processes[0]);

	await saveManifest(manifest);

	async function start(name: string, executable: string, args: string[], env?: NodeJS.ProcessEnv, instanceId?: string): Promise<void> {
		const log = await open(join(manifest.directory, `${name}.log`), 'a');
		const child = spawn(executable, args, {
			cwd         : manifest.directory,
			env         : { ...process.env, ...env },
			windowsHide : true,
			stdio       : [name.startsWith('hydra-') ? 'pipe' : 'ignore', log.fd, log.fd],
		});

		children.set(name, child);

		await new Promise<void>((resolve, reject) => {
			child.once('spawn', resolve);
			child.once('error', reject);
		});

		await log.close();

		const value = await identity(child.pid!);

		if (!value) throw new Error(`process_start_failed: ${name}`);

		const record: ProcessRecord = { ...value, name, ...(instanceId ? { instanceId } : {}) };

		manifest.processHistory.push(record);
		manifest.processes = manifest.processes.filter((p) => p.name !== name).concat(record);

		child.on('exit', (code, signal) => {
			record.exitCode = code;
			record.exitSignal = signal;

			if (manifest.geo && name.startsWith('hydra-') && !shuttingDown) {
				const index = Number(name.slice(6)),
					site = index < 2 ? 0 : 1;
				const survivor = [site * 2, site * 2 + 1].find((i) => i !== index && children.has(`hydra-${i}`) && !hasExited(children.get(`hydra-${i}`)!));

				void geoRoute(manifest, site, survivor ?? site * 2, survivor !== undefined).catch(() => {});
			}
		});

		await saveManifest(manifest);
	}

	async function hydra(index: number): Promise<void> {
		const config = hydraConfig(manifest, index);
		const file = join(manifest.directory, `hydra-${index}.json`);

		await writeFile(file, JSON.stringify(config, null, 2));

		const env = await databaseEnvironment(manifest, index);
		env.HYDRA_LAB_MIGRATION_DSN = undefined;

		await start(
			`hydra-${index}`,
			manifest.runtimeProfile?.build === 'release' ? binaries.hydraRelease : binaries.hydra,
			['serve', '--config', file, '--lab-stdin-shutdown'],
			env,
			config.instanceId,
		);

		await waitFor(
			async () => (await fetch(`http://127.0.0.1:${manifest.ports.hydra[index].operations}/livez`, { signal: AbortSignal.timeout(2000) })).ok,
			`hydra-${index}`,
			10000,
		);

		if (manifest.geo) await geoRoute(manifest, index < 2 ? 0 : 1, index, true);
	}

	async function stop(name: string, hard = false): Promise<void> {
		const child = children.get(name);

		if (!child) throw new Error('owned_handle_missing');

		const record = manifest.processes.find((p) => p.name === name)!;

		await stopOwnedChild({ child, record }, hard, (manifest.runtimeProfile?.gracePeriodMs ?? 10000) + 2000);
		await saveManifest(manifest);
	}

	async function caddy(): Promise<void> {
		const config = join(manifest.directory, 'caddy.json');

		await writeFile(config, JSON.stringify(caddyConfig(manifest), null, 2));

		const env = {
			APPDATA         : join(manifest.directory, 'private/caddy-config'),
			LOCALAPPDATA    : join(manifest.directory, 'private/caddy-data'),
			XDG_CONFIG_HOME : join(manifest.directory, 'private/caddy-config'),
			XDG_DATA_HOME   : join(manifest.directory, 'private/caddy-data'),
		};

		await command([binaries.caddy, 'validate', '--config', config], { env });
		await start('caddy', binaries.caddy, ['run', '--config', config], env);
		await waitFor(async () => (await fetch(`http://127.0.0.1:${manifest.ports.lb}/livez`, { signal: AbortSignal.timeout(2000) })).ok, 'local LB', 10000);
	}

	let shuttingDown = false;
	let lifecycleBusy = false;

	const server = Bun.serve({
		hostname           : '127.0.0.1',
		port               : manifest.ports.control,
		maxRequestBodySize : 16384,
		async fetch(request) {
			if (new URL(request.url).pathname === '/ready-probe') return readinessProbe(manifest, request);
			if (request.method !== 'POST' || request.headers.get('authorization') !== `Bearer ${privateValues.controlToken}`)
				return new Response(null, { status: 403 });

			const originalAction = new URL(request.url).pathname;
			const frontAction = originalAction.startsWith('/front/');
			const action = frontAction ? originalAction.slice(6) : originalAction;
			const lifecycleAction = [
				'/restart',
				'/stop',
				'/stop-all',
				'/shutdown',
				'/configure-runtime',
				'/front-mode',
				'/pg-ha/promote',
				'/pg-ha/standby',
				'/pg-ha/disconnect',
				'/geo-route',
				'/geo-pg',
			].includes(action);

			if (lifecycleAction && lifecycleBusy) return Response.json({ error: 'lifecycle_busy' }, { status: 409 });
			if (lifecycleAction) lifecycleBusy = true;
			try {
				if (shuttingDown) return Response.json({ error: 'shutdown_pending' }, { status: 409 });
				if (action === '/shutdown') {
					shuttingDown = true;

					try {
						const result = await shutdown();

						if (!result.complete) {
							shuttingDown = false;

							return Response.json(result, { status: 409 });
						}

						setTimeout(() => {
							server.stop(true).then(
								() => process.exit(0),
								() => process.exit(1),
							);
						}, 100);

						return Response.json(result);
					} catch {
						shuttingDown = false;
						manifest.status = 'shutdown_failed';

						await saveManifest(manifest);

						return Response.json({ error: 'shutdown_failed' }, { status: 409 });
					}
				}

				const body = (await request.json()) as {
					site?           : number;
					index?          : number;
					hard?           : boolean;
					route?          : string;
					fault?          : Fault;
					barrier?        : string;
					enabled?        : boolean;
					metadata?       : MetadataConfiguration | null;
					build?          : 'debug' | 'release';
					listPerSecond?  : number;
					gracePeriodMs?  : number;
					recoveryEpoch?  : number;
					historyLost?    : boolean;
					workerLimit?    : number | null;
					expandedBudget? : boolean;
					role?           : 'primary' | 'standby';
				};

				if (action === '/geo-route') {
					await geoRoute(manifest, body.site!, body.index!, body.enabled!);

					return Response.json({ applied: true });
				}

				if (action === '/geo-pg') {
					await geoPg(manifest, body.site!, body.enabled!);

					return Response.json({ applied: true });
				}

				if (action === '/front-mode') {
					if (typeof body.enabled !== 'boolean') throw new Error('front_mode_invalid');
					await stop('caddy', true);
					manifest.runtimeProfile = { ...manifest.runtimeProfile, frontFaults: body.enabled };

					await caddy();
					await saveManifest(manifest);

					return Response.json({ applied: true, frontFaults: body.enabled });
				}

				if (action === '/pg-commit-gate') {
					if (typeof body.enabled !== 'boolean') throw new Error('pg_fault_invalid');
					await pgCommitGate(manifest, body.enabled);

					return Response.json({ applied: true, enabled: body.enabled });
				}

				if (action.startsWith('/pg-ha/')) return Response.json(await pgHaControl(manifest, action, body));

				if (action === '/configure-runtime') {
					if ([...children].some(([name, child]) => name.startsWith('hydra-') && !hasExited(child)))
						throw new Error('runtime_change_requires_stopped');

					if (
						!['debug', 'release'].includes(body.build ?? '') ||
						!Number.isInteger(body.listPerSecond) ||
						body.listPerSecond! < 1 ||
						body.listPerSecond! > 1000 ||
						(body.gracePeriodMs !== undefined &&
							(!Number.isInteger(body.gracePeriodMs) || body.gracePeriodMs < 1000 || body.gracePeriodMs > 300000))
					)
						throw new Error('runtime_profile_invalid');

					if (body.recoveryEpoch !== undefined && (!Number.isSafeInteger(body.recoveryEpoch) || body.recoveryEpoch < 0))
						throw new Error('recovery_epoch_invalid');

					if (body.historyLost !== undefined && typeof body.historyLost !== 'boolean') throw new Error('recovery_loss_invalid');

					const expanded = body.expandedBudget ?? manifest.runtimeProfile.expandedBudget ?? false;

					if (typeof expanded !== 'boolean' || (expanded && (manifest.profile !== 'site' || manifest.ports.hydra.length !== 4)))
						throw new Error('expanded_budget_scope');

					const workers = body.workerLimit === undefined ? (manifest.runtimeProfile.workerLimit ?? null) : body.workerLimit;
					const divisor = manifest.profile === 'smoke' || expanded ? 2 : manifest.ports.hydra.length;

					if (workers !== null && (!Number.isInteger(workers) || workers < 1 || workers > 4 / divisor)) throw new Error('worker_limit_invalid');

					manifest.runtimeProfile = {
						...manifest.runtimeProfile,
						build          : body.build!,
						listPerSecond  : body.listPerSecond!,
						gracePeriodMs  : body.gracePeriodMs ?? 10000,
						recoveryEpoch  : body.recoveryEpoch ?? manifest.runtimeProfile.recoveryEpoch ?? 0,
						historyLost    : body.historyLost ?? manifest.runtimeProfile.historyLost ?? false,
						workerLimit    : workers,
						expandedBudget : expanded,
					};

					await saveManifest(manifest);

					return Response.json({ applied: true, runtimeProfile: manifest.runtimeProfile });
				}

				if (action === '/stop-all') {
					if (body.hard) throw new Error('stop_all_requires_graceful');

					const results = await Promise.allSettled(manifest.ports.hydra.map((_, index) => stop(`hydra-${index}`)));

					if (results.some((r) => r.status === 'rejected')) throw new Error('stop_all_incomplete');

					return Response.json({ stopped: manifest.ports.hydra.length, dependenciesPreserved: true });
				}

				if (action === '/restart' || action === '/stop') {
					const index = body.index ?? 0;

					if (!Number.isInteger(index) || index < 0 || index >= manifest.ports.hydra.length) throw new Error('instance_invalid');
					await stop(`hydra-${index}`, body.hard === true);

					if (action === '/restart') await hydra(index);
					return Response.json({ restarted: index, hard: body.hard === true });
				}

				if (frontAction && (!Number.isInteger(body.index) || body.index! < 0 || body.index! >= fronts.length)) throw new Error('instance_invalid');

				const proxy = frontAction ? fronts[body.index!] : proxies[body.route === 'A' ? 0 : body.route === 'B' ? 1 : -1];

				if (!proxy) throw new Error('route_invalid');
				if (action === '/fault' && body.fault) proxy.arm(body.fault);
				else if (action === '/policy-fixture' && typeof body.enabled === 'boolean') proxy.configurePolicyFixture(body.enabled);
				else if (action === '/metadata-fixture' && body.metadata !== undefined) proxy.configureMetadataFixture(body.metadata);
				else if (action === '/fault/clear') proxy.clear();
				else if (action === '/barrier/wait' && body.barrier) await proxy.waitReached(body.barrier);
				else if (action === '/barrier/release' && body.barrier) proxy.release(body.barrier);
				else if (action === '/events') return Response.json(proxy.events);
				else if (action === '/create-receipts') return Response.json(proxy.createReceipts.read());
				else if (action === '/stats') return Response.json(proxy.counters);
				else throw new Error('action_unavailable');

				return Response.json({ applied: true });
			} catch {
				return Response.json({ error: 'lab_control_rejected' }, { status: 409 });
			} finally {
				if (lifecycleAction) lifecycleBusy = false;
			}
		},
	});

	async function shutdown() {
		const result = await stopOwnedChildren(
			[...children].map(([name, child]) => ({
				child,
				record: manifest.processes.find((record) => record.name === name)!,
			})),
			(manifest.runtimeProfile?.gracePeriodMs ?? 10000) + 2000,
		);

		if (result.complete) for (const proxy of [...proxies, ...fronts]) await proxy.close();
		manifest.status = result.complete ? 'stopped' : 'shutdown_failed';

		await saveManifest(manifest);

		return result;
	}

	try {
		await proxies[0].listen(manifest.ports.semanticA);
		await proxies[1].listen(manifest.ports.semanticB);

		for (let index = 0; index < fronts.length; index++) await fronts[index].listen(manifest.ports.hydra[index].frontS3);
		await start('toxiproxy', binaries.toxiproxy, ['-host', '127.0.0.1', '-port', String(manifest.ports.toxiproxy)]);

		const api = `http://127.0.0.1:${manifest.ports.toxiproxy}`;

		await waitFor(async () => (await fetch(api + '/version', { signal: AbortSignal.timeout(2000) })).ok, 'toxiproxy', 10000);

		for (const [name, listen, upstream] of [
			['A', manifest.ports.tcpA, manifest.ports.semanticA],
			['B', manifest.ports.tcpB, manifest.ports.semanticB],
			['PG', manifest.ports.tcpPg, manifest.ports.pg],
			['edge-A', manifest.ports.edgeA, manifest.ports.sourceA],
			['edge-B', manifest.ports.edgeB, manifest.ports.sourceB],
			...(manifest.geo
				? ([
						['PG-two', manifest.ports.tcpPgTwo, manifest.ports.pgStandby],
						['peer-one', manifest.ports.peerOne, manifest.ports.hydra[0].peer],
						['peer-two', manifest.ports.peerTwo, manifest.ports.hydra[2].peer],
					] as const)
				: []),
		] as const) {
			if (!listen) continue;

			const response = await fetch(api + '/proxies', {
				method  : 'POST',
				headers : { 'content-type': 'application/json' },
				signal  : AbortSignal.timeout(5000),
				body    : JSON.stringify({ name, listen: `127.0.0.1:${listen}`, upstream: `127.0.0.1:${upstream}`, enabled: true }),
			});

			if (!response.ok) throw new Error('toxiproxy_route_failed');
		}

		await migrateDatabase(manifest);

		if (manifest.geo) await migrateDatabase(manifest, binaries.hydra, 2);

		for (let index = 0; index < manifest.ports.hydra.length; index++) await hydra(index);

		await caddy();
		manifest.status = 'running';

		await saveManifest(manifest);
	} catch (error) {
		manifest.status = 'failed';

		await saveManifest(manifest);

		for (const [name, child] of children) {
			child.stdin?.end();

			if (!name.startsWith('hydra-')) child.kill('SIGKILL');
		}

		for (const proxy of [...proxies, ...fronts]) await proxy.close();
		await server.stop(true);

		throw error;
	}
}

if (import.meta.main) {
	try {
		await coordinate(await readManifest(process.argv[process.argv.indexOf('--run-id') + 1]));
	} catch (error) {
		console.error(error instanceof Error ? error.message : 'coordinator_failed');
		process.exitCode = 1;
	}
}
