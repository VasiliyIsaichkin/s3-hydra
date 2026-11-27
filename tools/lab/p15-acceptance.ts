import assert from 'node:assert/strict';
import { access, mkdir } from 'node:fs/promises';
import { join } from 'node:path';

import { cleanupEvidence, verifyCleanupAbsence } from './cleanup-evidence';
import { databaseEnvironment } from './database';
import { up } from './lifecycle';
import { binaries, labBase, root, type Manifest } from './model';
import { peerCleanupAbsent } from './p11-cleanup';
import { bootstrapPeer, geoSql, PeerClient } from './p11-client';
import { recordCommand, sha256, writeProof } from './p14-proof';
import { unitDatabase } from './p14-rust';
import { browserAccess } from './p15-access-browser';
import { browserLogin, browserOrigin, ownedBrowser, runBrowserCase, storageFromBrowser, themesAndLayout } from './p15-browser';
import { browserLive, browserPrimary, browserRetryAfter } from './p15-live-browser';
import { browserRecovery, browserRecoveryReplacement, browserRecoveryS3, prepareP15Inert } from './p15-recovery-browser';
import { cleanup, down } from './resources';
import { readManifest } from './system';
import { codeSnapshot, exclusiveTest } from './test-guard';
import type { CaseResult } from './acceptance-gate';

type Registry = { schemaVersion: number; required: string[]; guards: string[] };

const staticCommands: [string, string[]][] = [
	['ui-types', ['bun', 'run', 'check:ui']],
	['ui-tests', ['bun', 'run', 'test:ui']],
	['format', ['bun', 'run', 'format:check']],
	['types', ['bun', 'run', 'check:types']],
	['openapi', ['bun', 'run', 'check:openapi']],
	['generated', ['bun', 'run', 'check:generated']],
	['docs', ['bun', 'run', 'check:docs']],
	['dependency-policy', ['bun', 'run', 'check:dependencies']],
	['build-app', ['bun', 'run', 'build:app']],
	['assets', ['cargo', 'test', '--offline', '--locked', '--features', 'embedded-ui', '--lib', 's15_assets']],
	['clippy', ['cargo', 'clippy', '--offline', '--locked', '--features', 'embedded-ui', '--all-targets', '--', '-D', 'warnings']],
];

function safe(error: unknown) {
	const message = error instanceof Error ? error.message : 'P15_unknown_failure';

	return [...PeerClient.canaries].some((value) => value && message.includes(value)) ? 'P15_sensitive_failure_redacted' : message.slice(0, 850);
}

async function clean(input: Manifest) {
	const latest = await readManifest(input.runId);

	try {
		const proof = await cleanupEvidence(latest, [...PeerClient.canaries]);

		return proof.verified && (await peerCleanupAbsent(latest));
	} catch (failure) {
		const current = await readManifest(input.runId).catch(() => null);

		if (current) {
			if (current.status !== 'stopped') await down(current);

			const removed = await cleanup(await readManifest(input.runId), true);

			await verifyCleanupAbsence(current, removed);
		}

		throw failure;
	}
}

async function tlsProof(m: Manifest) {
	const path = browserOrigin(m) + '/login';
	const ca = await Bun.file(join(m.directory, 'private/ca.crt')).text();
	const wrong = await Bun.file(join(m.directory, 'private/wrong-ca.crt')).text();
	const response = await fetch(path, { headers: { Accept: 'text/html' }, tls: { ca } });

	assert.equal(response.status, 200);
	assert.match(await response.text(), /s3-hydra/);
	await assert.rejects(fetch(path, { headers: { Accept: 'text/html' }, tls: { ca: wrong } }));

	return { verifiedLocalCaAndHostname: true, untrustedCaRejected: true };
}

export async function acceptanceP15(seed: number) {
	const acceptanceId = crypto.randomUUID();
	const directory = join(root, '.local/results', acceptanceId);

	return exclusiveTest(join(root, '.local/data-tests.lock'), acceptanceId, async () => {
		await access(join(labBase, 'active.json')).then(
			() => {
				throw new Error('P15_requires_idle_lab');
			},
			(error: NodeJS.ErrnoException) => {
				if (error.code !== 'ENOENT') throw error;
			},
		);

		await mkdir(directory, { recursive: true });

		const registry = (await Bun.file(join(root, 'docs/contracts/P15-acceptance-cases.json')).json()) as Registry;

		assert.equal(registry.schemaVersion, 1);
		assert.equal(new Set(registry.required).size, registry.required.length);

		const before = await codeSnapshot();

		await writeProof(join(directory, 'source-snapshot.json'), before);

		const evidence = new Map<string, CaseResult>();
		const runs: { runId: string; cleaned: boolean }[] = [];
		const failures: string[] = [];

		PeerClient.canaries.clear();

		let binary: string | null = null;
		let sourceStable = false;
		let binaryStable = false;

		const record = (id: string, pass: boolean, details?: unknown) => {
			assert(!evidence.has(id), 'P15_duplicate_result:' + id);
			evidence.set(id, { id, pass, details });
			console.log(JSON.stringify({ P15: id, pass }));
		};
		const runCase = runBrowserCase(record);
		const command = async (id: string, argv: string[], env?: NodeJS.ProcessEnv) => {
			const actual = argv[0] === 'bun' ? [process.execPath, ...argv.slice(1)] : argv;
			const result = await recordCommand(directory, id.replace(':', '-') + '.txt', actual, { env, canaries: [...PeerClient.canaries] });

			record(id, result.exit === 0, { exit: result.exit, file: result.file, sha256: result.sha256 });

			return result.exit === 0;
		};
		const owned = async (name: string, run: (m: Manifest) => Promise<void>, standalone = false) => {
			let manifest: Manifest | undefined;

			try {
				manifest = await up('geo', seed, undefined, 'minio', {}, (created) => {
					manifest = created;

					if (standalone) created.runtimeProfile.recoveryStandalone = true;
				});

				await run(manifest);
			} catch (failure) {
				failures.push(name + ':' + safe(failure));
			} finally {
				if (manifest) {
					try {
						runs.push({ runId: manifest.runId, cleaned: await clean(manifest) });
					} catch (failure) {
						runs.push({ runId: manifest.runId, cleaned: false });
						failures.push('cleanup:' + safe(failure));
					}
				}
			}
		};

		try {
			let ready = true;

			for (const [id, argv] of staticCommands) {
				ready = (await command('STATIC:' + id, argv)) && ready;

				if (id === 'build-app' && !evidence.get('STATIC:build-app')?.pass) break;
			}

			binary = evidence.get('STATIC:build-app')?.pass ? await sha256(binaries.hydra) : null;

			if (binary && ready) {
				await owned('geo', async (m) => {
					console.log(JSON.stringify({ P15: 'geo', runId: m.runId }));

					const isolated = await unitDatabase(m, 0, 'hydra_p14_unit');

					await command(
						'RUST:attention-access-sse',
						[
							'cargo',
							'test',
							'--offline',
							'--locked',
							'--features',
							'embedded-ui',
							'--test',
							's15_attention',
							'--test',
							's15_access',
							'--test',
							's14_sse',
							'--',
							'--test-threads=1',
						],
						{
							...(await databaseEnvironment(m)),
							...isolated.env,
							HYDRA_STATE_TEST_CONFIG : join(m.directory, 'migration.json'),
							RUST_MIN_STACK          : '8388608',
						},
					);

					await runCase('tls', () => tlsProof(m));

					const client = await bootstrapPeer(m);
					const chrome = await ownedBrowser(m, 'chrome');

					try {
						const page = await chrome.newPage();

						await browserLogin(page, m);

						const fixture = await storageFromBrowser(page, client, seed, record);

						try {
							await browserLive(page, client, record);
						} catch (failure) {
							failures.push('live:' + safe(failure));
						}

						await runCase('sse-retry-after', () => browserRetryAfter(page, client));
						await runCase('site-primary', () => browserPrimary(page, client));
						await runCase('themes-layout', () => themesAndLayout(page, directory));
						await browserAccess(page, m, record);
						await browserRecovery(page, m, record, fixture);

						await runCase('edge', async () => {
							const edge = await ownedBrowser(m, 'msedge', 1);

							try {
								const remote = await edge.newPage();

								await browserLogin(remote, m);

								const exported = await geoSql(
									m,
									1,
									"SELECT id::text FROM hydra.recovery_operation WHERE kind='journal_export' ORDER BY created_at DESC LIMIT 1",
								);

								assert.match(exported, /^[0-9a-f-]{36}$/i);
								await remote.goto('/operations/' + exported);
								await remote.getByRole('heading', { name: 'Экспорт журнала', exact: true }).waitFor();
								await remote.goto('/buckets/' + fixture.bucket);
								await remote.getByRole('heading', { name: 'Локальный бакет', exact: true }).waitFor();
								assert.notEqual(browserOrigin(m), browserOrigin(m, 1));

								return {
									site                       : 1,
									role                       : 'full_access',
									snapshotAfterJournalExport : true,
									exportedOperation          : exported,
									userAgent                  : await remote.evaluate(() => navigator.userAgent),
								};
							} finally {
								await edge.close();
							}
						});

						// Replacement retires the old identity, so it runs last on an owned geo profile.
						await browserRecoveryReplacement(page, m, record);
					} finally {
						await chrome.close();
					}
				});

				if (runs.at(-1)?.cleaned)
					await owned(
						'inert',
						async (m) => {
							console.log(JSON.stringify({ P15: 'inert', runId: m.runId }));

							const prepared = await prepareP15Inert(m);
							const chrome = await ownedBrowser(prepared.manifest, 'chrome');

							try {
								const page = await chrome.newPage();

								await browserLogin(page, prepared.manifest, prepared.admin);
								await browserRecoveryS3(page, prepared.manifest, record);
							} finally {
								await chrome.close();
							}
						},
						true,
					);
			}
		} catch (failure) {
			failures.push('acceptance:' + safe(failure));
		} finally {
			sourceStable = before.digest === (await codeSnapshot()).digest;
			binaryStable = !!binary && binary === (await sha256(binaries.hydra).catch(() => null));
		}

		const guards = { 'source-stable': sourceStable, 'binary-stable': binaryStable, cleanup: !!runs.length && runs.every((run) => run.cleaned) };
		const missing = registry.required.filter((id) => !evidence.get(id)?.pass);
		const testsPassed = !missing.length && !failures.length;
		const passed = testsPassed && registry.guards.every((name) => guards[name as keyof typeof guards]);
		const status = passed ? 'phase_gate_passed' : 'FAIL';
		const path = join(directory, 'P15.json');

		await writeProof(path, {
			acceptanceId,
			seed,
			status,
			tests_passed      : testsPassed,
			phase_gate_passed : passed,
			source            : before.digest,
			binary,
			runs,
			guards,
			failures,
			missing,
			evidence: [...evidence.values()],
		});

		return { acceptanceId, path, status, exitCode: passed ? 0 : 1, missing, failures };
	});
}
