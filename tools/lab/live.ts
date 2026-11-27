import { strict as assert } from 'node:assert';
import { createHash } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { stream } from './generator';
import { up } from './lifecycle';
import { binaries, root, type Manifest } from './model';
import { native, independentHash, pgTls } from './oracle';
import { assertResources, control, down } from './resources';
import { safetyCanaries } from './safety';
import { semanticLive } from './semantic-live';
import { docker, identity, readManifest } from './system';

export async function liveChecks(initial: Manifest) {
	let manifest = initial;

	const results: { id: string; expected: string; actual: unknown; status: string }[] = [];
	const directory = join(root, '.local/results', manifest.runId);

	await mkdir(directory, { recursive: true });

	const ca = await readFile(join(manifest.directory, 'private/ca.crt'), 'utf8');
	const wrong = await readFile(join(manifest.directory, 'private/wrong-ca.crt'), 'utf8');
	const origin = (route: number) => manifest.sources[route].origin;
	const object = `p01-${manifest.runId}`;
	const objectUrl = (route: number) => `${origin(route)}/${manifest.sources[route].bucket}/${object}`;
	const check = async (id: string, expected: string, action: () => Promise<unknown>) => {
		try {
			const actual = await action();

			results.push({ id, expected, actual, status: 'PASS' });
		} catch (error) {
			results.push({ id, expected, actual: error instanceof Error ? error.message : 'failed', status: 'FAIL' });

			throw error;
		}
	};
	const sql = (query: string) =>
		docker(['exec', '-i', `${manifest.project}-pg`, 'psql', '-U', 'hydra_lab', '-d', 'hydra_lab', '-v', 'ON_ERROR_STOP=1', '-At'], { input: query });
	const tcp = async (route: string, enabled: boolean) => {
		const response = await fetch(`http://127.0.0.1:${manifest.ports.toxiproxy}/proxies/${route}`, {
			method  : 'POST',
			headers : { 'content-type': 'application/json' },
			body    : JSON.stringify({ enabled }),
		});

		assert(response.ok);
		await response.arrayBuffer();
	};

	try {
		await check('ownership', 'Все ресурсы принадлежат run ID; published ports loopback', async () => {
			await assertResources(manifest);

			return 'validated';
		});

		await check('tls', 'Источники и PG принимают только верные CA/SAN', async () => {
			for (let route = 0; route < 2; route++) {
				assert.equal((await native(`${origin(route)}/${manifest.sources[route].bucket}`, ca)).status, 200);
				await assert.rejects(native(origin(route), wrong));
				await assert.rejects(native(origin(route).replace('localhost', '127.0.0.1'), ca));
			}

			await pgTls(manifest.ports.tcpPg, ca);
			await assert.rejects(pgTls(manifest.ports.tcpPg, wrong));
			await assert.rejects(pgTls(manifest.ports.tcpPg, ca, 'wrong.invalid'));
			assert.equal(await docker(['exec', `${manifest.project}-pg`, 'stat', '-c', '%a %U', '/tls/pg.key']), '600 postgres');

			return { sources: 2, pg: true, wrongCaRejected: true, wrongSanRejected: true, pgKey: '600 postgres' };
		});

		await check('operations_lb', 'LB распределяет /livez; ingress готов, unsigned S3 запрещён; peer не создан', async () => {
			const upstreams = new Set<string>();

			for (let index = 0; index < 8; index++) {
				const response = await fetch(`http://127.0.0.1:${manifest.ports.lb}/livez`);

				assert.equal(response.status, 200);
				upstreams.add(response.headers.get('x-hydra-lab-upstream')!);
				await response.arrayBuffer();
			}

			assert.equal(upstreams.size, manifest.ports.hydra.length);

			const ready = await fetch(`http://127.0.0.1:${manifest.ports.lb}/readyz`);

			assert.equal(ready.status, 200);

			const value = (await ready.json()) as { s3Ready: boolean; managementReady: boolean };

			assert.equal(value.s3Ready, true);
			assert.equal(value.managementReady, true);

			for (const ports of manifest.ports.hydra) {
				const denied = await fetch(`http://127.0.0.1:${ports.s3}/`, { signal: AbortSignal.timeout(1000) });

				assert.equal(denied.status, 403);
				await denied.arrayBuffer();
				await assert.rejects(fetch(`http://127.0.0.1:${ports.peer}/`, { signal: AbortSignal.timeout(1000) }));
			}

			return { processes: upstreams.size, readiness: value };
		});

		const size = 8 * 1024 * 1024 + 17;
		const hash = independentHash(manifest.seed, size);

		await check('stream_oracle', '8MiB+17 байт каждого native источника совпадают с независимым SHA256', async () => {
			for (let route = 0; route < 2; route++) {
				assert.equal((await native(objectUrl(route), ca, { method: 'PUT', body: stream(manifest.seed, size), length: size })).status, 200);

				const actual = await native(objectUrl(route), ca);

				assert.equal(actual.size, size);
				assert.equal(actual.sha256, hash);
			}

			await sql(
				`CREATE TABLE IF NOT EXISTS lab_p01_marker (id text PRIMARY KEY); INSERT INTO lab_p01_marker VALUES ('${manifest.runId}') ON CONFLICT DO NOTHING;`,
			);

			return { seed: manifest.seed, bytes: size, sha256: hash, maxGeneratorChunk: 65536, oracleChunk: 32768 };
		});

		await check('independent_tcp_faults', 'Отказы A/B/PG изолированы и устраняются отдельно', async () => {
			for (const { route } of manifest.faultSchedule) {
				await tcp(route, false);

				try {
					if (route === 'PG') await assert.rejects(pgTls(manifest.ports.tcpPg, ca));
					else {
						const index = route === 'A' ? 0 : 1;

						try {
							assert((await native(objectUrl(index), ca)).status >= 500);
						} catch (error) {
							if (error instanceof assert.AssertionError) throw error;
						}
					}

					for (let index = 0; index < 2; index++)
						if ((index === 0 ? 'A' : 'B') !== route) assert.equal((await native(objectUrl(index), ca)).sha256, hash);

					if (route !== 'PG') await pgTls(manifest.ports.tcpPg, ca);
				} finally {
					await tcp(route, true);
				}
			}

			return ['A', 'B', 'PG'];
		});

		await check('semantic_barrier', 'Запрос удерживается до явного release; ответ backend точный', async () => {
			const barrier = `seed-${manifest.seed}-semantic`;

			await control(manifest, 'fault', { route: 'A', fault: { kind: 'barrier', barrier } });

			let completed = false;

			const pending = native(objectUrl(0), ca).then((value) => {
				completed = true;

				return value;
			});

			await control(manifest, 'barrier/wait', { route: 'A', barrier });
			assert.equal(completed, false);
			await control(manifest, 'barrier/release', { route: 'A', barrier });
			assert.equal((await pending).sha256, hash);

			return { barrier, completedAfterRelease: true };
		});

		await check('native_semantic_faults', 'Все semantic modes проверены перед настоящим S3Mock', () => semanticLive(manifest, ca));
		await check('cleanup_negative_controls', 'cleanup отказывается от чужого PID/volume/junction до мутации', () => safetyCanaries(manifest));

		await check('native_shutdown', 'Graceful stdin EOF и отдельный hard kill реально меняют PID/instance ID', async () => {
			const before = (await readManifest(manifest.runId)).processes.find((p) => p.name === 'hydra-0')!;

			await control(manifest, 'restart', { index: 0 });
			manifest = await readManifest(manifest.runId);

			const graceful = manifest.processes.find((p) => p.name === 'hydra-0')!;

			assert.notEqual(graceful.pid, before.pid);
			assert.notEqual(graceful.instanceId, before.instanceId);
			assert.equal(await identity(before.pid), undefined);
			await control(manifest, 'restart', { index: 0, hard: true });
			manifest = await readManifest(manifest.runId);

			const hard = manifest.processes.find((p) => p.name === 'hydra-0')!;

			assert.notEqual(hard.pid, graceful.pid);
			assert.notEqual(hard.instanceId, graceful.instanceId);
			assert.equal(await identity(graceful.pid), undefined);

			return { before, graceful, hard, executable: binaries.hydra };
		});

		await check('restart_persistence', 'down сохраняет PG и обе S3; restart сохраняет IDs и bytes', async () => {
			const stable = { installationId: manifest.installationId, siteId: manifest.siteId };

			await down(manifest);
			manifest = await up(manifest.profile, manifest.seed, manifest.runId);

			assert.equal(manifest.installationId, stable.installationId);
			assert.equal(manifest.siteId, stable.siteId);
			assert.equal(await sql('SELECT id FROM lab_p01_marker;'), manifest.runId);

			for (let route = 0; route < 2; route++) {
				const actual = await native(objectUrl(route), ca);

				assert.equal(actual.size, size);
				assert.equal(actual.sha256, hash);
			}

			return { ...stable, pgMarker: manifest.runId, sha256: hash };
		});

		return { status: 'PASS', runId: manifest.runId, seed: manifest.seed, results };
	} finally {
		const evidence = {
			stage         : 'P01',
			runId         : manifest.runId,
			profile       : manifest.profile,
			seed          : manifest.seed,
			faultSchedule : manifest.faultSchedule,
			results,
			status      : results.length === 10 && results.every((r) => r.status === 'PASS') ? 'PASS' : 'FAIL',
			limitations : ['S3 gateway/management/PG runtime не реализованы P01', 'S3Mock subset и synthetic credentials', 'Production SLO не измерены'],
		};
		const json = JSON.stringify(evidence, null, 2) + '\n';

		await writeFile(join(directory, 'P01.json'), json);
		await writeFile(join(directory, 'P01.sha256'), createHash('sha256').update(json).digest('hex') + '\n');
	}
}
