import { access, mkdir } from 'node:fs/promises';
import { join } from 'node:path';

import { cleanupEvidence, verifyCleanupAbsence } from './cleanup-evidence';
import { doctor } from './doctor';
import { secrets } from './fixtures';
import { up } from './lifecycle';
import { binaries, labBase, root, type Manifest } from './model';
import { peerCleanupAbsent } from './p11-cleanup';
import { bootstrapPeer, PeerClient, setupPeer } from './p11-client';
import { httpP14 } from './p14-http';
import { proveFreshLedgers, proveUpgrade } from './p14-migrations';
import { recordCommand, sha256, writeProof } from './p14-proof';
import { p14Registry, p14Result } from './p14-results';
import { compileP14, runP14Rust, unitDatabase } from './p14-rust';
import { requireCurrentStatic } from './p14-static';
import { cleanup, down } from './resources';
import { assertSecretOutputAbsent } from './secret-output';
import { readManifest } from './system';
import { codeSnapshot, exclusiveTest } from './test-guard';
import type { CaseResult } from './acceptance-gate';

type CleanupProof = { runId: string; profile: 'geo' | 'site'; verified: boolean; artifactsSaved: boolean };

async function requireIdleLab() {
	await access(join(labBase, 'active.json')).then(
		() => {
			throw new Error('acceptance_requires_idle_lab');
		},
		(error) => {
			if (error.code !== 'ENOENT') throw error;
		},
	);
}

function safeError(error: unknown) {
	const message = error instanceof Error ? error.message : 'P14_unknown_failure';

	return [...PeerClient.canaries].some((value) => value && message.includes(value)) ? 'P14_secret_in_error_redacted' : message.slice(0, 1200);
}

async function collectRunCleanup(manifest: Manifest) {
	const current = await readManifest(manifest.runId);
	const directory = join(root, '.local/results', current.runId);

	let proof: Awaited<ReturnType<typeof cleanupEvidence>>,
		artifactsSaved = true;

	try {
		proof = await cleanupEvidence(current, [...PeerClient.canaries]);
	} catch (error) {
		artifactsSaved = false;

		// A failed artifact collection must still remove the run's resources.
		// cleanup verifies the current manifest, process identities and labels.
		await mkdir(directory, { recursive: true });

		const latest = await readManifest(current.runId);

		if (latest.status !== 'stopped') await down(latest);

		const removed = await cleanup(await readManifest(latest.runId), true);

		proof = await verifyCleanupAbsence(latest, removed);

		await writeProof(join(directory, 'P14-cleanup-capture-fault.json'), { error: safeError(error) });
	}

	return { runId: current.runId, verified: proof.verified && (await peerCleanupAbsent(current)), artifactsSaved };
}

async function auditRunLogs(m: Manifest) {
	const directory = join(root, '.local/results', m.runId);
	const logs = ['caddy.log', 'coordinator.log', ...m.ports.hydra.map((_, index) => `hydra-${index}.log`)];

	for (const name of logs) assertSecretOutputAbsent(await Bun.file(join(directory, name)).text(), [...PeerClient.canaries]);
	return logs.length;
}

export async function acceptanceP14(seed: number) {
	const acceptanceId = crypto.randomUUID();

	return exclusiveTest(join(root, '.local/data-tests.lock'), acceptanceId, async () => {
		await requireIdleLab();
		PeerClient.canaries.clear();

		const directory = join(root, '.local/results', acceptanceId);
		const { registry, operations, required } = await p14Registry();
		const before = await codeSnapshot();
		const staticProof = await requireCurrentStatic(before.digest);

		await mkdir(directory, { recursive: true });
		await writeProof(join(directory, 'source-snapshot.json'), before);

		const evidence: CaseResult[] = [],
			cleanups: CleanupProof[] = [],
			runs: string[] = [],
			failures: string[] = [];
		const guard = (name: string, pass: boolean, details?: unknown) => evidence.push({ id: 'GUARD:' + name, pass, details });

		let binary = '',
			versions: Awaited<ReturnType<typeof doctor>> | undefined,
			compiled: Awaited<ReturnType<typeof compileP14>> = [];

		const save = async (status = 'running') => {
			const result = p14Result(required, registry.guards, evidence);

			await writeProof(join(directory, 'P14.json'), {
				acceptanceId,
				seed,
				status,
				tests_passed      : result.testsPassed,
				phase_gate_passed : status === 'phase_gate_passed',
				source            : before.digest,
				binary,
				static: staticProof,
				versions,
				runs,
				cleanups,
				compiled,
				failures,
				evidence,
				missing : result.cases.filter((row) => !row.pass).map((row) => row.id),
				scope   : 'Windows/MSVC and owned Docker loopback geo/site; P14 and selected regressions',
			});
		};
		const record = async (rows: CaseResult[]) => {
			evidence.push(...rows);
			await save();
		};

		try {
			versions = await doctor();
			compiled = await compileP14(directory, registry.targets);

			const build = await recordCommand(directory, 'rust-build.txt', ['cargo', 'build', '-j2', '--locked', '--bin', 's3-hydra']);

			if (build.exit !== 0 || before.digest !== (await codeSnapshot()).digest) throw new Error('P14_build_or_source_preflight_failed');
			binary = await sha256(binaries.hydra);
		} catch (error) {
			failures.push('preflight:' + safeError(error));
			await save('FAIL');

			return { acceptanceId, path: join(directory, 'P14.json'), status: 'FAIL', exitCode: 1, failures };
		}

		let checkedLogs = 0;
		let httpScanned = false;

		const owned = async (profile: 'geo' | 'site', work: (m: Manifest) => Promise<void>) => {
			let manifest: Manifest | undefined;

			try {
				manifest = await up(profile, seed, undefined, 'minio', {}, (created) => {
					manifest = created;

					runs.push(created.runId);
				});

				const values = await secrets(manifest);

				for (const value of [
					values.pgPassword,
					values.runtimePassword,
					values.migrationPassword,
					values.controlToken,
					values.s3Access,
					values.s3Secret,
					...Object.values(values.keyring.keys),
				])
					if (value) PeerClient.canaries.add(value);

				console.log(JSON.stringify({ P14: profile, runId: manifest.runId }));
				await work(manifest);
			} catch (error) {
				failures.push(profile + ':' + safeError(error));
			} finally {
				if (manifest) {
					try {
						const result = await collectRunCleanup(manifest);

						cleanups.push({ ...result, profile });

						if (result.artifactsSaved) checkedLogs += await auditRunLogs(manifest);
					} catch (error) {
						failures.push(profile + ':cleanup:' + safeError(error));
					}
				}

				await save();
			}
		};

		await save();

		await owned('geo', async (m) => {
			const ledgers = await proveFreshLedgers(m, before.files);

			guard('APPLIED_MIGRATIONS_AND_RUNTIME_ROLE', true, ledgers);
			guard('UPGRADE_110', true, await proveUpgrade(m, directory, before.files));

			const isolated = await unitDatabase(m, 0, 'hydra_p14_unit');
			const peer = await unitDatabase(m, 1, 'hydra_p14_unit');

			await record(await runP14Rust(m, directory, compiled, isolated, peer));

			const geo = await bootstrapPeer(m);
			const fixture = await setupPeer(geo);

			await httpP14(geo, fixture, operations, record);
			httpScanned = true;
		});

		if (cleanups.length === 1 && cleanups[0]?.verified) await owned('site', async (m) => record(await runP14Rust(m, directory, compiled)));

		guard('CANARIES', checkedLogs === 10 && httpScanned, { logFiles: checkedLogs, httpBodiesAndSseFramesScanned: httpScanned });
		guard('SOURCE_STABILITY', before.digest === (await codeSnapshot()).digest);

		guard(
			'BINARY_STABILITY',
			binary === (await sha256(binaries.hydra)) &&
				(await Promise.all(compiled.map(async (row) => row.sha256 === (await sha256(row.executable))))).every(Boolean),
		);

		guard('STATIC', true, staticProof);
		guard('CLEANUP', cleanups.length === 2 && cleanups.every((row) => row.verified && row.artifactsSaved), cleanups);

		const result = p14Result(required, registry.guards, evidence);
		const status = failures.length > 0 && result.phaseGatePassed ? 'FAIL' : result.status;

		await save(status);

		return {
			acceptanceId,
			path: join(directory, 'P14.json'),
			status,
			exitCode: status === 'phase_gate_passed' ? 0 : 1,
			failures,
			missing: result.cases.filter((row) => !row.pass).map((row) => row.id),
		};
	});
}
