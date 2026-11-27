import { createHash } from 'node:crypto';
import { access, mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { phaseStatus, requiredResults, nativeResults } from './acceptance-gate';
import { cleanupEvidence } from './cleanup-evidence';
import { dataChecksLocked } from './data-test';
import { doctor } from './doctor';
import { up } from './lifecycle';
import { root, labBase, type Manifest, type InstanceOptions } from './model';
import { preflightControls } from './p10-preflight';
import { P10Records, type Registry } from './p10-records';
import { p10Static } from './p10-static';
import { readManifest } from './system';
import { exclusiveTest, codeSnapshot } from './test-guard';

type Target = [stage: string, target: string, filter?: string];

export async function acceptanceP10(seed: number) {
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

		const registry = JSON.parse(await readFile(join(root, 'docs/contracts/P10-acceptance-cases.json'), 'utf8')) as Registry;

		if (registry.schemaVersion !== 2 || registry.families.length !== 55 || registry.families.some((f) => !f.executions?.length))
			throw new Error('P10_acceptance_registry_incomplete');

		const preflight = await preflightControls();
		const before = await codeSnapshot(),
			record = new P10Records(registry, before.digest);

		record.cases.push(...preflight);

		const reviewPath = join(root, '.local/reviews/P10/final-review.json');
		const reviewRaw = await readFile(reviewPath, 'utf8');
		const review = JSON.parse(reviewRaw) as { sourceDigest?: string; approved?: boolean; independent?: boolean; criticalImportantOpen?: number };

		if (review.sourceDigest !== before.digest || !review.approved || !review.independent || review.criticalImportantOpen !== 0)
			throw new Error('p10_independent_review_required');

		const reviewSha256 = createHash('sha256').update(reviewRaw).digest('hex');
		const versions = await doctor(),
			began = Date.now();
		const mandatory = [
			...Object.keys(registry.rust),
			...Object.entries(registry.rust).flatMap(([stage, r]) => r.required.map((test) => `${stage}:${test}`)),
			...registry.families.flatMap((f) => f.variants.map((v) => `${f.id}:${v}`)),
			...registry.http.map((h) => `HTTP:${h}`),
			'HTTP',
			'CHECKSUM_MATRIX',
			'LARGE_EVIDENCE',
			'STATIC',
			'DEPENDENCIES',
			'FALLOW',
			'HISTORICAL',
			'REVIEW',
		];
		const save = async (status: string) =>
			writeFile(
				join(directory, 'P10-acceptance.json'),
				JSON.stringify(
					{
						acceptanceId: id,
						status,
						seed,
						scope        : 'owned local Windows/MSVC and Docker only; no real S3/k8s/deploy',
						beganAt      : new Date(began).toISOString(),
						updatedAt    : new Date().toISOString(),
						sourceDigest : before.digest,
						versions,
						reviewSha256,
						mandatoryCases: mandatory,
						...record.serializable(),
						p06GatePassed : status === 'phase_gate_passed',
						m1GatePassed  : status === 'phase_gate_passed',
						m2GatePassed  : status === 'phase_gate_passed',
					},
					null,
					2,
				),
			);
		const owned = async (
			profile : 'smoke' | 'site' | 'pg-ha',
			fixture : 's3mock' | 'minio',
			options : InstanceOptions,
			targets : Target[],
			extra?  : (m: Manifest) => Promise<void>,
		) => {
			if (Date.now() - began > 8 * 3600000) throw new Error('p10_aggregate_deadline');

			let active: Manifest | undefined;

			try {
				active = await up(profile, seed, undefined, fixture, options, (m) => {
					active = m;
				});

				for (const [stage, target, filter] of targets) {
					await record.record(stage, await dataChecksLocked(active, target, filter), await readManifest(active.runId));
					await save('running');
				}

				await extra?.(active);
			} finally {
				if (active) {
					const proof = await cleanupEvidence(await readManifest(active.runId));

					record.cleanups.push({ runId: active.runId, verified: proof.verified });
					await save('running');
				}
			}
		};

		await save('running');

		try {
			await owned('smoke', 's3mock', {}, [['M0', 'm0_regression']]);

			await owned(
				'site',
				'minio',
				{ instances: 2 },
				[
					['P05', 's05_s3_api'],
					['P06', 's06_fanout'],
					['P07', 's07_versions_mutations'],
					['P08', 's08_multipart'],
					['P09', 's09_observation'],
					['SCALE', 's09_scale'],
					['PHOTOS', 's09_photos'],
					['LARGE', 's08_large'],
					['P10_SITE', 's10_multiinstance'],
					['P10_CLEANUP', 's10_cleanup'],
				],
				async (m) => {
					await record.large(m.runId);

					const dir = join(root, '.local/results', m.runId),
						protocol = JSON.parse(await readFile(join(dir, 'p08-protocol.json'), 'utf8'));
					const http = requiredResults(
						registry.http,
						protocol.results.map((r: { name: string; pass: boolean }) => ({ id: r.name, status: r.pass ? 'PASS' : 'FAIL' })),
					).map((r) => ({ ...r, id: `HTTP:${r.id}` }));

					record.cases.push(...http, { id: 'HTTP', pass: protocol.pass && http.every((r) => r.pass) });

					const matrix = JSON.parse(await readFile(join(dir, 'p08-checksum-native-matrix.json'), 'utf8')),
						native = nativeResults(registry.nativeForms, matrix);

					record.cases.push(...native.map((r) => ({ ...r, id: `NATIVE:${r.id}` })), { id: 'CHECKSUM_MATRIX', pass: native.every((r) => r.pass) });
				},
			);

			await owned('site', 'minio', { instances: 1 }, [
				['P10_N1_LB', 's10_multiinstance', 'lb::t10_lb_01'],
				['P10_N1_DRAIN', 's10_multiinstance', 'resource_drain::'],
			]);

			await owned('site', 'minio', { instances: 4 }, [
				['P10_N4_LB', 's10_multiinstance', 'lb::t10_lb_01'],
				['P10_N4', 's10_site_limits'],
			]);

			await owned('pg-ha', 'minio', { pgMode: 'sync' }, [['P10_PG_SYNC', 's10_pg_ha']]);
			await owned('pg-ha', 'minio', { pgMode: 'async' }, [['P10_PG_ASYNC', 's10_pg_ha']]);
			await owned('pg-ha', 'minio', { pgMode: 'async', pgLossCase: true }, [['P10_PG_LOSS', 's10_pg_ha']]);

			for (const count of [1, 2, 4] as const) {
				const targets: Target[] = [[`P10_BENCH_N${count}`, 's10_performance', 'performance::t10_bench_owned_profile']];

				if (count === 2) targets.push(['P10_BENCH_STREAMS', 's10_performance', 'performance_stream::t10_bench_streams']);
				await owned('site', 'minio', { instances: count }, targets, count === 2 ? (m) => record.stream(m.runId) : undefined);
			}

			record.cases.push(...(await p10Static(directory)));
			record.bindings();

			const reviewStable = reviewRaw === (await readFile(reviewPath, 'utf8'));

			record.cases.push({ id: 'REVIEW', pass: reviewStable, details: { sourceDigest: review.sourceDigest, reviewSha256 } });

			const stable = before.digest === (await codeSnapshot()).digest;
			const withoutGate = mandatory.filter((k) => k !== 'T10-GATE-01:full-acceptance-cleanup');
			const complete =
				phaseStatus(withoutGate, record.cases, record.cleanups.length === 10 && record.cleanups.every((c) => c.verified), stable) ===
				'phase_gate_passed';

			record.cases.push({ id: 'T10-GATE-01:full-acceptance-cleanup', pass: complete });
			await save(phaseStatus(mandatory, record.cases, complete, stable));
		} catch (error) {
			record.errors.push(error instanceof Error ? error.message : 'P10_acceptance_failed');
			await save('FAIL');
		}

		const result = JSON.parse(await readFile(join(directory, 'P10-acceptance.json'), 'utf8'));

		return {
			acceptanceId  : id,
			status        : result.status,
			exitCode      : result.status === 'phase_gate_passed' ? 0 : 1,
			report        : join(directory, 'P10-acceptance.json'),
			p06GatePassed : result.p06GatePassed,
			m1GatePassed  : result.m1GatePassed,
			m2GatePassed  : result.m2GatePassed,
		};
	});
}
