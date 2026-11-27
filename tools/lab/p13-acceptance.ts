import { createHash } from 'node:crypto';
import { access, mkdir } from 'node:fs/promises';
import { join } from 'node:path';

import { type CaseResult } from './acceptance-gate';
import { cleanupEvidence } from './cleanup-evidence';
import { dataChecksLocked } from './data-test';
import { doctor } from './doctor';
import { up } from './lifecycle';
import { root, labBase, type Manifest } from './model';
import { peerCleanupAbsent } from './p11-cleanup';
import { bootstrapPeer, setupPeer, PeerClient, geoSql } from './p11-client';
import { peerUnit } from './p11-tests';
import { AutonomousClient, dualWriter } from './p12-client';
import { autonomousConflicts } from './p12-conflicts';
import { autonomousControl } from './p12-control';
import { autonomousFailures } from './p12-failures';
import { autonomousForeground, autonomousReads } from './p12-foreground';
import { autonomousMultipart } from './p12-multipart';
import { projectionBoundaries } from './p13-boundaries';
import { recoveryFailureEvidence } from './p13-diagnostics';
import { firstMultipartAfterReplicatedPolicy } from './p13-first-multipart';
import { intactSnapshotRejoin } from './p13-http';
import { allPgLost } from './p13-reconstruct';
import { freshIdentityRejoin } from './p13-replacement';
import { type P13Registry, p13Requirements, p13FinalResults } from './p13-results';
import { peerTestPki } from './peer-pki';
import { assertSecretOutputAbsent } from './secret-output';
import { readManifest } from './system';
import { exclusiveTest, codeSnapshot } from './test-guard';

async function sha(path: string) {
	return createHash('sha256')
		.update(await Bun.file(path).bytes())
		.digest('hex');
}

export async function acceptanceP13(seed: number) {
	const id = crypto.randomUUID();

	return exclusiveTest(join(root, '.local/data-tests.lock'), id, async () => {
		await access(join(labBase, 'active.json')).then(
			() => {
				throw new Error('acceptance_requires_idle_lab');
			},
			(e) => {
				if (e.code !== 'ENOENT') throw e;
			},
		);

		const registry = (await Bun.file(join(root, 'docs/contracts/P13-acceptance-cases.json')).json()) as P13Registry;

		p13Requirements(registry);

		const before = await codeSnapshot();
		const staticProof = (await Bun.file(join(root, '.local/reviews/P13/static.json'))
			.json()
			.catch(() => null)) as { pass: boolean; source: string } | null;

		if (!staticProof?.pass || staticProof.source !== before.digest) throw new Error('P13_current_static_evidence_required');

		const directory = join(root, '.local/results', id);

		await mkdir(directory, { recursive: true });

		const versions = await doctor(),
			evidence: CaseResult[] = [],
			runs: string[] = [],
			cleanups: { runId: string; verified: boolean }[] = [],
			units: unknown[] = [];
		const allowed = new Set(Object.values(registry.proofs).flat());

		let binary = '';

		const add = (value: CaseResult) => {
			if (allowed.has(value.id)) evidence.push(value);
		};
		const save = async (status: string, error?: string) =>
			Bun.write(
				join(directory, 'P13-acceptance.json'),
				JSON.stringify(
					{
						acceptanceId: id,
						seed,
						status,
						scope  : 'owned local P13; no providers/k8s/deploy/UI/load qualification',
						source : before.digest,
						binary,
						versions,
						runs,
						cleanups,
						units,
						evidence,
						...(error ? { error } : {}),
					},
					null,
					2,
				),
			);
		const owned = async (profile: 'geo' | 'site', work: (m: Manifest) => Promise<void>) => {
			let manifest: Manifest | undefined;

			try {
				manifest = await up(profile, seed, undefined, 'minio', {}, (created) => {
					manifest = created;
				});

				runs.push(manifest.runId);
				await work(manifest);
			} catch (error) {
				if (manifest) await recoveryFailureEvidence(await readManifest(manifest.runId)).catch(() => {});
				throw error;
			} finally {
				if (manifest) {
					const latest = await readManifest(manifest.runId);
					const proof = await cleanupEvidence(latest);
					const absent = await peerCleanupAbsent(latest);

					cleanups.push({ runId: manifest.runId, verified: proof.verified && absent });
					await save('running');
				}
			}
		};

		await save('running');

		try {
			await owned('geo', async (m) => {
				await peerTestPki(m);

				for (const ignored of [false, true]) {
					const unit = await peerUnit(m, 's13_recovery', undefined, { ignored });

					units.push(unit);

					for (const test of unit.tests)
						if (test.status !== 'IGNORED')
							add({ id: 'RUST:' + test.id, pass: test.status === 'PASS', details: { raw: unit.raw, source: unit.source } });
				}

				for (const regression of registry.peerRegression) {
					const unit = await peerUnit(m, regression.target, undefined, { filters: regression.required });

					units.push(unit);

					for (const name of regression.required)
						add({
							id      : `PEER_REGRESSION:${regression.target}:${name}`,
							pass    : unit.tests.some((v) => v.id === name && v.status === 'PASS'),
							details : { raw: unit.raw, source: unit.source },
						});
				}

				binary = await sha(join(root, 'target/debug/s3-hydra.exe'));

				const bootstrap = await bootstrapPeer(m),
					fixture = await setupPeer(bootstrap),
					client = new AutonomousClient(m, bootstrap.ca);

				for (const [site, session] of bootstrap.sessions) client.sessions.set(site, session);
				for (const check of [
					dualWriter,
					autonomousForeground,
					autonomousReads,
					autonomousControl,
					autonomousMultipart,
					autonomousConflicts,
					autonomousFailures,
				]) {
					console.log(JSON.stringify({ P13: 'targeted_P12_HTTP', case: check.name }));

					for (const name of await check(client, fixture)) add({ id: 'HTTP:' + name, pass: true });
					add({ id: 'HTTP:P12:' + check.name, pass: true });
					await save('running');
				}

				for (const name of await firstMultipartAfterReplicatedPolicy(client, fixture)) add({ id: name, pass: true });
				for (const name of await intactSnapshotRejoin(client, fixture)) add({ id: name, pass: true });
				for (const name of await projectionBoundaries(m)) add({ id: name, pass: true });

				const replacement = await freshIdentityRejoin(client, fixture);

				for (const name of replacement.proofs) add({ id: name, pass: true });

				const reconstruction = await allPgLost(replacement.client, replacement.fixture);

				for (const name of reconstruction.proofs) add({ id: name, pass: true });
				for (const name of ['caddy.log', 'coordinator.log', ...m.ports.hydra.map((_, i) => `hydra-${i}.log`)])
					assertSecretOutputAbsent(await Bun.file(join(m.directory, name)).text(), [...PeerClient.canaries].filter(Boolean));

				add({ id: 'GUARD:CANARIES', pass: true });

				const migrations = Object.keys(before.files)
					.filter((p) => p.startsWith('migrations/'))
					.sort();

				let applied = true;

				for (const site of [0, 1] as const) {
					const raw = await geoSql(m, site, "SELECT version::text||':'||encode(digest,'hex') FROM hydra.schema_migration ORDER BY version");
					const rows = raw.split(/\r?\n/);

					applied &&=
						rows.length === migrations.length &&
						rows.every((row) => {
							const [v, hash] = row.split(':');

							return before.files[migrations[Number(v) - 1]!] === hash;
						});
				}

				add({ id: 'GUARD:MIGRATIONS', pass: applied });
			});

			await owned('site', async (m) => {
				for (const check of registry.regression) {
					const result = await dataChecksLocked(await readManifest(m.runId), check.target, check.filter);

					if (result.status !== 'PASS' || !('testCases' in result)) throw new Error('P13_regression_failed:' + check.filter);
					for (const name of check.required)
						add({
							id   : `REGRESSION:${check.stage}:${name}`,
							pass : result.testCases.some((v: { id: string; status: string }) => v.id === name && v.status === 'PASS'),
						});

					await save('running');
				}
			});

			add({ id: 'GUARD:SOURCE_STABILITY', pass: before.digest === (await codeSnapshot()).digest });
			add({ id: 'GUARD:BINARY_STABILITY', pass: !!binary && binary === (await sha(join(root, 'target/debug/s3-hydra.exe'))) });
			add({ id: 'GUARD:STATIC', pass: staticProof.pass });
			add({ id: 'GUARD:CLEANUP', pass: cleanups.length === 2 && cleanups.every((v) => v.verified) });

			const final = p13FinalResults(registry, evidence);

			await save(final.status);
			await Bun.write(join(directory, 'P13-final.json'), JSON.stringify({ ...final, source: before.digest, binary, runs, cleanups }, null, 2));

			return {
				acceptanceId : id,
				status       : final.status,
				path         : join(directory, 'P13-final.json'),
				missing      : final.cases.filter((v) => !v.pass).map((v) => v.id),
			};
		} catch (error) {
			await save('FAIL', error instanceof Error ? error.message : 'P13_acceptance_failed');

			throw error;
		}
	});
}
