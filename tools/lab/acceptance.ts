import { access, mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { phaseStatus, testCases, requiredResults, nativeResults, largeEvidence, type CaseResult } from './acceptance-gate';
import { cleanupEvidence } from './cleanup-evidence';
import { dataChecksLocked } from './data-test';
import { doctor } from './doctor';
import { up } from './lifecycle';
import { root, labBase, type Manifest } from './model';
import { exclusiveTest, codeSnapshot } from './test-guard';

const baseGroups = ['M0', 'P05', 'P06', 'P07', 'P08', 'LARGE', 'LARGE_EVIDENCE', 'HTTP', 'CHECKSUM_MATRIX', 'STATIC'];
const checks = [
	['cargo', 'fmt', '--all', '--', '--check'],
	['cargo', 'clippy', '--locked', '--all-targets', '--', '-D', 'warnings'],
	...['format:ts:check', 'check:types', 'check:generated', 'check:openapi', 'check:docs', 'check:dependencies'].map((s) => ['bun', 'run', s]),
	['bun', 'test', 'tools/lab', 'tools/contracts', 'checks/docs'],
];

export async function acceptance(seed: number, phase: 'P08' | 'P09' = 'P08') {
	const groups = [...baseGroups, ...(phase === 'P09' ? ['P09', 'SCALE', 'PHOTOS'] : [])];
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

		const before = await codeSnapshot();
		const registry = JSON.parse(await readFile(join(root, `docs/contracts/${phase}-acceptance-cases.json`), 'utf8')) as {
			schemaVersion : number;
			rust          : Record<string, { required: string[]; allowedIgnored: string[] }>;
			http          : string[];
			nativeForms   : { algorithm: string; type: string }[];
		};

		if (
			registry.schemaVersion !== 1 ||
			['M0', 'P05', 'P06', 'P07', 'P08', 'LARGE', ...(phase === 'P09' ? ['P09', 'SCALE', 'PHOTOS'] : [])].some(
				(stage) => !registry.rust[stage]?.required.length,
			)
		)
			throw new Error('acceptance_registry_invalid');

		const mandatory = [
			...groups,
			...Object.entries(registry.rust).flatMap(([stage, r]) => r.required.map((id) => `${stage}:${id}`)),
			...registry.http.map((id) => `HTTP:${id}`),
		];
		const versions = await doctor();
		const cases: CaseResult[] = [];
		const reports: unknown[] = [];
		const cleanups: unknown[] = [];
		const errors: string[] = [];
		const recordRust = async (stage: string, report: Awaited<ReturnType<typeof dataChecksLocked>>) => {
			const entry = registry.rust[stage];
			const actual = 'raw' in report ? testCases(await readFile(join(root, '.local/results', report.runId, report.raw), 'utf8')) : [];
			const checked = requiredResults(entry.required, actual, entry.allowedIgnored).map((row) => ({ ...row, id: `${stage}:${row.id}` }));

			cases.push(...checked);

			return checked.every((row) => row.pass);
		};

		let active: Manifest | undefined;
		let dataId: string | undefined;

		const save = async (status: string) =>
			writeFile(
				join(directory, `${phase}-acceptance.json`),
				JSON.stringify(
					{
						acceptanceId: id,
						status,
						scope: 'owned local fixtures; no cloud/k8s/deploy',
						seed,
						versions,
						sourceDigest   : before.digest,
						mandatoryCases : mandatory,
						registry,
						cases,
						reports,
						cleanups,
						errors,
						dataRunId: dataId,
					},
					null,
					2,
				),
			);

		await save('running');

		try {
			active = await up('smoke', seed, undefined, 's3mock');

			const m0 = await dataChecksLocked(active, 'm0_regression');

			reports.push(m0);

			const m0Passed = m0.status === 'PASS' && (await recordRust('M0', m0));

			cases.push({ id: 'M0', pass: m0Passed });

			if (!m0Passed) throw new Error('acceptance_M0_failed');
			cleanups.push(await cleanupEvidence(active));
			active = undefined;
			active = await up('site', seed, undefined, 'minio');
			dataId = active.runId;

			const targets: [string, string][] = [
				['P05', 's05_s3_api'],
				['P06', 's06_fanout'],
				['P07', 's07_versions_mutations'],
				['P08', 's08_multipart'],
			];

			if (phase === 'P09') targets.push(['P09', 's09_observation'], ['SCALE', 's09_scale'], ['PHOTOS', 's09_photos']);
			targets.push(['LARGE', 's08_large']);

			for (const [stage, target] of targets) {
				const report = await dataChecksLocked(active, target);

				reports.push(report);

				const pass = report.status === 'PASS' && (await recordRust(stage, report));

				cases.push({ id: stage, pass });

				await save('running');

				if (!pass) throw new Error(`acceptance_${stage}_failed`);
			}

			const resultDir = join(root, '.local/results', active.runId);

			cases.push({ id: 'LARGE_EVIDENCE', pass: largeEvidence(JSON.parse(await readFile(join(resultDir, 'p08-large.json'), 'utf8'))) });

			const protocol = JSON.parse(await readFile(join(resultDir, 'p08-protocol.json'), 'utf8')) as {
				pass    : boolean;
				results : { name: string; pass: boolean }[];
			};

			const httpCases = requiredResults(
				registry.http,
				protocol.results.map((r) => ({ id: r.name, status: r.pass ? 'PASS' : 'FAIL' })),
			).map((r) => ({ ...r, id: `HTTP:${r.id}` }));

			cases.push({ id: 'HTTP', pass: protocol.pass && httpCases.every((r) => r.pass) }, ...httpCases);

			const matrix = JSON.parse(await readFile(join(resultDir, 'p08-checksum-native-matrix.json'), 'utf8')) as {
				algorithm : string;
				type      : string;
				source    : string;
				state     : string;
				cleanup   : string;
			}[];

			const nativeCases = nativeResults(registry.nativeForms, matrix).map((r) => ({ ...r, id: `NATIVE:${r.id}` }));

			cases.push({ id: 'CHECKSUM_MATRIX', pass: nativeCases.every((r) => r.pass) }, ...nativeCases);

			let staticPass = true;

			for (let index = 0; index < checks.length; index++) {
				const argv = checks[index];
				const child = Bun.spawn(argv, { cwd: root, stdout: 'pipe', stderr: 'pipe', windowsHide: true, timeout: 600000 });
				const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

				await writeFile(join(directory, `static-${index}.txt`), out + '\n' + err + `\nexit=${code}\n`);
				cases.push({ id: `STATIC:${argv.join(' ')}`, pass: code === 0 });
				staticPass &&= code === 0;
			}

			cases.push({ id: 'STATIC', pass: staticPass });

			const stable = before.digest === (await codeSnapshot()).digest;

			await save(phaseStatus(mandatory, cases, false, stable));
		} catch (error) {
			errors.push(error instanceof Error ? error.message : 'acceptance_failed');
		} finally {
			if (active) {
				try {
					cleanups.push(await cleanupEvidence(active));
				} catch {
					errors.push('acceptance_cleanup_failed');
				}
			}
		}

		const sourceStable = before.digest === (await codeSnapshot()).digest;
		const cleaned = cleanups.length === 2 && errors.length === 0;
		const status = phaseStatus(mandatory, cases, cleaned, sourceStable);
		const finalStatus = errors.length ? 'FAIL' : status;

		await save(finalStatus);

		return {
			acceptanceId : id,
			status       : finalStatus,
			exitCode     : finalStatus === 'phase_gate_passed' ? 0 : 1,
			sourceStable,
			dataRunId : dataId,
			report    : join(directory, `${phase}-acceptance.json`),
			errors,
		};
	});
}
