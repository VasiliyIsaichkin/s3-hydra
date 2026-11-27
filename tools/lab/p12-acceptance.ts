import { createHash } from 'node:crypto';
import { access, mkdir } from 'node:fs/promises';
import { join } from 'node:path';

import { type CaseResult, requiredResults, phaseStatus } from './acceptance-gate';
import { cleanupEvidence } from './cleanup-evidence';
import { dataChecksLocked } from './data-test';
import { doctor } from './doctor';
import { up } from './lifecycle';
import { root, labBase, type Manifest } from './model';
import { peerCleanupAbsent } from './p11-cleanup';
import { bootstrapPeer, setupPeer, PeerClient, geoSql } from './p11-client';
import { peerUnit } from './p11-tests';
import { autonomousBackground } from './p12-background';
import { AutonomousClient, dualWriter } from './p12-client';
import { autonomousConflicts } from './p12-conflicts';
import { autonomousControl } from './p12-control';
import { autonomousFailures, autonomousManualGate } from './p12-failures';
import { autonomousForeground, autonomousReads } from './p12-foreground';
import { autonomousHints } from './p12-hints';
import { autonomousMultipart } from './p12-multipart';
import { autonomousPayloadLoss, autonomousSurvivingCopy } from './p12-payload';
import { autonomousVersions } from './p12-versions';
import { peerTestPki } from './peer-pki';
import { assertSecretOutputAbsent } from './secret-output';
import { readManifest } from './system';
import { exclusiveTest, codeSnapshot } from './test-guard';

export type P12Registry = {
	schemaVersion   : number;
	families        : { id: string; variants: { name: string; requires: string[] }[] }[];
	required        : string[];
	peerRequired    : string[];
	runtimeRequired : string[];
	runtimeEvidence : string[];
	regression      : { stage: string; target: string; filter: string; required: string[] }[];
};

export function p12Requirements(r: P12Registry) {
	const ids = [
		...r.required.map((x) => 'RUST:' + x),
		...r.peerRequired.map((x) => 'P11:' + x),
		...r.runtimeRequired.map((x) => 'HTTP:' + x),
		...r.runtimeEvidence,
		...r.regression.flatMap((x) => x.required.map((t) => x.stage + ':' + t)),
		...r.families.flatMap((f) => f.variants.map((v) => 'FAMILY:' + f.id + ':' + v.name)),
		'SOURCE_STABILITY',
		'BINARY_STABILITY',
		'STATIC',
		'OWNED_CLEANUP',
		'MIGRATIONS',
		'CANARIES',
	];

	if (r.schemaVersion !== 2 || r.families.length !== 15 || !r.required.length || !r.peerRequired.length || ids.length !== new Set(ids).size)
		throw new Error('P12_registry_incomplete');

	for (const f of r.families)
		for (const v of f.variants)
			if (!v.requires.length || v.requires.some((x) => !ids.includes(x) || x.startsWith('FAMILY:'))) throw new Error('P12_registry_proof_missing');

	return ids;
}

export function p12FinalResults(registry: P12Registry, evidence: CaseResult[], guards: CaseResult[]) {
	const cases = [...evidence, ...guards];

	for (const f of registry.families)
		for (const v of f.variants)
			cases.push({
				id      : 'FAMILY:' + f.id + ':' + v.name,
				pass    : v.requires.every((id) => cases.some((c) => c.id === id && c.pass)),
				details : { proofs: v.requires },
			});

	const mandatory = p12Requirements(registry);

	if (new Set(cases.map((c) => c.id)).size !== cases.length || cases.some((c) => !mandatory.includes(c.id)))
		throw new Error('P12_duplicate_or_unregistered_result');

	return {
		cases,
		status: phaseStatus(
			mandatory,
			cases,
			cases.some((c) => c.id === 'OWNED_CLEANUP' && c.pass),
			cases.some((c) => c.id === 'SOURCE_STABILITY' && c.pass),
		),
	};
}

const sha = async (path: string) =>
	createHash('sha256')
		.update(await Bun.file(path).bytes())
		.digest('hex');

export async function acceptanceP12(seed: number) {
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

		const registry = (await Bun.file(join(root, 'docs/contracts/P12-acceptance-cases.json')).json()) as P12Registry;
		const mandatory = p12Requirements(registry),
			before = await codeSnapshot();
		const staticProof = (await Bun.file(join(root, '.local/reviews/P12/static.json'))
			.json()
			.catch(() => null)) as { pass: boolean; source: string } | null;

		if (!staticProof?.pass || staticProof.source !== before.digest) throw new Error('P12_current_static_evidence_required');

		const versions = await doctor(),
			cases: CaseResult[] = [],
			runs: string[] = [],
			cleanups: { runId: string; verified: boolean }[] = [];

		let binary = '';

		const save = async (status: string, error?: string) =>
			Bun.write(
				join(directory, 'P12-acceptance.json'),
				JSON.stringify(
					{
						acceptanceId: id,
						seed,
						status,
						scope  : 'owned local autonomous geo; no real S3/k8s/deploy/benchmarks/P13',
						source : before.digest,
						binary,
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

					if (!(await peerCleanupAbsent(m))) throw new Error('P12_labeled_resource_remains');
					cleanups.push({ runId: m.runId, verified: proof.verified });
					await save('running');
				}
			}
		};

		await save('running');

		try {
			await owned('geo', async (m) => {
				await peerTestPki(m);

				const unit = await peerUnit(m, 's12_autonomy');

				cases.push(...requiredResults(registry.required, unit.tests).map((c) => ({ ...c, id: 'RUST:' + c.id })));

				const peer = await peerUnit(m);

				cases.push(...requiredResults(registry.peerRequired, peer.tests).map((c) => ({ ...c, id: 'P11:' + c.id })));
				binary = await sha(join(root, 'target/debug/s3-hydra.exe'));

				const bootstrap = await bootstrapPeer(m),
					f = await setupPeer(bootstrap),
					client = new AutonomousClient(m, bootstrap.ca);

				for (const [site, session] of bootstrap.sessions) client.sessions.set(site, session);

				const checks = [
					dualWriter,
					autonomousForeground,
					autonomousControl,
					autonomousReads,
					autonomousHints,
					autonomousMultipart,
					autonomousConflicts,
					autonomousVersions,
					autonomousPayloadLoss,
					autonomousSurvivingCopy,
					autonomousBackground,
					autonomousFailures,
					autonomousManualGate,
				];

				if (JSON.stringify(checks.map((f) => f.name)) !== JSON.stringify(registry.runtimeRequired)) throw new Error('P12_runtime_registry_mismatch');
				for (const check of checks) {
					console.log(JSON.stringify({ P12: check.name, state: 'running' }));

					for (const key of await check(client, f)) cases.push({ id: key, pass: true });
					cases.push({ id: 'HTTP:' + check.name, pass: true });
					await save('running');
				}

				for (const name of ['caddy.log', 'coordinator.log', ...m.ports.hydra.map((_, i) => `hydra-${i}.log`)])
					assertSecretOutputAbsent(await Bun.file(join(m.directory, name)).text(), [...PeerClient.canaries].filter(Boolean));

				cases.push({ id: 'CANARIES', pass: true });

				const migrations = Object.keys(before.files)
						.filter((p) => p.startsWith('migrations/'))
						.sort(),
					proofs = [];

				for (const site of [0, 1] as const) {
					const raw = await geoSql(m, site, "SELECT version::text||':'||encode(digest,'hex') FROM hydra.schema_migration ORDER BY version");
					const rows = raw.split(/\r?\n/).map((row) => {
						const [v, hash] = row.split(':');

						return { version: Number(v), hash };
					});

					proofs.push({
						site,
						rows,
						pass: rows.length === migrations.length && rows.every((r) => before.files[migrations[r.version - 1]!] == r.hash),
					});
				}

				await Bun.write(join(directory, 'applied-migrations.json'), JSON.stringify(proofs, null, 2));
				cases.push({ id: 'MIGRATIONS', pass: proofs.every((p) => p.pass) });
			});

			await owned('site', async (m) => {
				for (const r of registry.regression) {
					console.log(JSON.stringify({ P12: 'regression', case: r.filter }));

					const result = await dataChecksLocked(await readManifest(m.runId), r.target, r.filter);

					if (result.status !== 'PASS' || !('testCases' in result) || !Array.isArray(result.testCases))
						throw new Error('P12_regression_failed:' + r.filter);

					cases.push(...requiredResults(r.required, result.testCases).map((c) => ({ ...c, id: r.stage + ':' + c.id })));
					await save('running');
				}
			});

			cases.push({ id: 'OWNED_CLEANUP', pass: cleanups.length === 2 && cleanups.every((c) => c.verified) });

			const final = p12FinalResults(registry, cases, [
				{ id: 'SOURCE_STABILITY', pass: before.digest === (await codeSnapshot()).digest },
				{ id: 'BINARY_STABILITY', pass: binary === (await sha(join(root, 'target/debug/s3-hydra.exe'))), details: { binary } },
				{ id: 'STATIC', pass: staticProof.pass && staticProof.source === before.digest },
			]);

			cases.splice(0, cases.length, ...final.cases);

			const status = final.status;

			await save(status);

			return { acceptanceId: id, status, report: join(directory, 'P12-acceptance.json') };
		} catch (e) {
			let message = e instanceof Error ? e.message : 'P12_failed';

			const frames =
				e instanceof Error
					? (e.stack ?? '')
							.split('\n')
							.map((line) => line.match(/tools[\\/]lab[\\/][\w-]+\.ts:\d+:\d+/)?.[0])
							.filter(Boolean)
							.slice(0, 4)
					: [];

			if (frames.length) message += '\n' + frames.join('\n');

			try {
				assertSecretOutputAbsent(message, [...PeerClient.canaries]);
			} catch {
				message = 'P12_failed_secret_redacted';
			}

			await save('FAIL', message);

			throw new Error(message);
		}
	});
}
