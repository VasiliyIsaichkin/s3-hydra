import { createHash } from 'node:crypto';
import { access, mkdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { type CaseResult, requiredResults, phaseStatus } from './acceptance-gate';
import { cleanupEvidence } from './cleanup-evidence';
import { dataChecksLocked } from './data-test';
import { doctor } from './doctor';
import { up } from './lifecycle';
import { root, labBase, type Manifest } from './model';
import { peerAuth } from './p11-auth';
import { peerCatalog } from './p11-catalog';
import { peerCleanupAbsent } from './p11-cleanup';
import { bootstrapPeer, setupPeer, PeerClient } from './p11-client';
import { peerFailures } from './p11-failures';
import { peerImport } from './p11-import';
import { peerMultipart } from './p11-multipart';
import { peerObservation } from './p11-observation';
import { peerStandby } from './p11-standby';
import { peerUnit } from './p11-tests';
import { peerTestPki } from './peer-pki';
import { assertSecretOutputAbsent } from './secret-output';
import { readManifest } from './system';
import { exclusiveTest, codeSnapshot } from './test-guard';

type Registry = {
	schemaVersion   : number;
	families        : { id: string; variants: string[] }[];
	required        : string[];
	runtimeRequired : string[];
	regression      : { stage: string; target: string; filter: string; required: string[] }[];
};

const sha = async (path: string) =>
	createHash('sha256')
		.update(await readFile(path))
		.digest('hex');

export async function acceptanceP11(seed: number) {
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

		const directory = join(root, '.local/results', id);

		await mkdir(directory, { recursive: true });

		const registry = (await Bun.file(join(root, 'docs/contracts/P11-acceptance-cases.json')).json()) as Registry;

		if (registry.schemaVersion !== 2 || registry.families.length !== 12 || registry.regression.length !== 8) throw new Error('P11_registry_incomplete');

		const before = await codeSnapshot();
		const staticProof = (await Bun.file(join(root, '.local/reviews/P11/static.json'))
			.json()
			.catch(() => null)) as { source?: string; pass?: boolean } | null;

		if (!staticProof?.pass || staticProof.source !== before.digest) throw new Error('P11_current_static_evidence_required');

		const versions = await doctor();
		const cases: CaseResult[] = [],
			runs: string[] = [],
			cleanups: { runId: string; verified: boolean }[] = [];
		const mandatory = [
			...registry.families.flatMap((f) => f.variants.map((v) => `${f.id}:${v}`)),
			...registry.required.map((t) => 'RUST:' + t),
			...registry.runtimeRequired.map((name) => 'HTTP:' + name),
			...registry.regression.flatMap((r) => r.required.map((t) => r.stage + ':' + t)),
			'SOURCE_STABILITY',
			'BINARY_STABILITY',
			'STATIC',
		];
		const save = async (status: string, error?: string) =>
			Bun.write(
				join(directory, 'P11-acceptance.json'),
				JSON.stringify(
					{
						acceptanceId: id,
						seed,
						status,
						scope  : 'owned local geo, single writer; no real S3/k8s/deploy/benchmarks',
						source : before.digest,
						versions,
						runs,
						cleanups,
						mandatory,
						cases,
						...(error ? { error } : {}),
					},
					null,
					2,
				),
			);
		const owned = async (profile: 'geo' | 'site', work: (m: Manifest) => Promise<void>) => {
			let m: Manifest | undefined;

			try {
				m = await up(profile, seed, undefined, 'minio', {}, (created) => {
					m = created;
				});

				runs.push(m.runId);
				await work(m);
			} finally {
				if (m) {
					const proof = await cleanupEvidence(await readManifest(m.runId));

					if (!(await peerCleanupAbsent(m))) throw new Error('P11_labeled_resource_remains');

					cleanups.push({ runId: m.runId, verified: proof.verified });
					await save('running');
				}
			}
		};

		await save('running');

		try {
			await owned('geo', async (m) => {
				await peerTestPki(m);

				const unit = await peerUnit(m);

				cases.push(...unit.cases, ...requiredResults(registry.required, unit.tests).map((c) => ({ ...c, id: 'RUST:' + c.id })));

				const binary = await sha(join(root, 'target/debug/s3-hydra.exe'));
				const client = await bootstrapPeer(m),
					fixture = await setupPeer(client);

				cases.push({ id: 'T11-CONFIG:bootstrap-primary', pass: true });

				for (const check of [peerStandby, peerMultipart, peerAuth, peerCatalog, peerObservation, peerFailures]) {
					for (const caseId of await check(client, fixture)) cases.push({ id: caseId, pass: true });
					cases.push({ id: 'HTTP:' + check.name, pass: true });
					await save('running');
				}

				for (const caseId of await peerImport(client)) cases.push({ id: caseId, pass: true });
				cases.push({ id: 'HTTP:peerImport', pass: true });

				for (const name of ['caddy.log', 'coordinator.log', ...m.ports.hydra.map((_, i) => `hydra-${i}.log`)]) {
					const raw = await Bun.file(join(m.directory, name)).text();

					assertSecretOutputAbsent(raw, [...PeerClient.canaries].filter(Boolean));
				}

				cases.push({ id: 'BINARY_STABILITY', pass: binary === (await sha(join(root, 'target/debug/s3-hydra.exe'))), details: { binary } });
			});

			await owned('site', async (m) => {
				for (const r of registry.regression) {
					const result = await dataChecksLocked(await readManifest(m.runId), r.target, r.filter);

					if (result.status !== 'PASS') throw new Error('P11_regression_failed:' + r.stage);

					const tests = 'testCases' in result ? result.testCases : undefined;

					if (!Array.isArray(tests)) throw new Error('P11_regression_missing_results');
					cases.push(...requiredResults(r.required, tests).map((c) => ({ ...c, id: r.stage + ':' + c.id })));
					await save('running');
				}
			});

			cases.push({ id: 'T11-FAILURE:cleanup', pass: cleanups.length === 2 && cleanups.every((c) => c.verified) });
			cases.push({ id: 'SOURCE_STABILITY', pass: before.digest === (await codeSnapshot()).digest });

			// The static artifact is hash-bound and produced after all code changes.
			const validation = (await Bun.file(join(root, '.local/reviews/P11/static.json')).json()) as { source: string; pass: boolean };

			cases.push({ id: 'STATIC', pass: validation.source === before.digest && validation.pass });

			const status = phaseStatus(
				mandatory,
				cases,
				cleanups.length === 2 && cleanups.every((c) => c.verified),
				before.digest === (await codeSnapshot()).digest,
			);

			await save(status);

			return { acceptanceId: id, status, report: join(directory, 'P11-acceptance.json') };
		} catch (e) {
			await save('FAIL', e instanceof Error ? e.message : 'P11_failed');

			throw e;
		}
	});
}
