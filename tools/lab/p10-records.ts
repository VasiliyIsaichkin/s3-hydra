import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { requiredResults, largeEvidence, type CaseResult } from './acceptance-gate';
import { root, type Manifest } from './model';
import { checkBoundEvidence, runtimeEvidence } from './p10-evidence';
import { recoveryEvidence, resourceEvidence } from './p10-resource-evidence';
import type { dataChecksLocked } from './data-test';

type Report = Awaited<ReturnType<typeof dataChecksLocked>>;
export type Execution = {
	kind        : 'rust' | 'cleanup' | 'preflight' | 'unit' | 'artifact' | 'gate';
	target      : string;
	test        : string;
	instances   : number;
	variants    : string[];
	pgMode?     : 'sync' | 'async';
	pgLossCase? : boolean;
};

export type Registry = {
	schemaVersion : number;
	rust          : Record<string, { required: string[]; allowedIgnored: string[] }>;
	families      : { id: string; target: string; test: string; variants: string[]; executions: Execution[] }[];
	http          : string[];
	nativeForms   : { algorithm: string; type: string }[];
};

export class P10Records {
	readonly cases    : CaseResult[] = [];
	readonly reports  : { stage: string; report: Report; profile: string; instances: number; pgMode?: string; pgLossCase?: boolean; raw: string }[] = [];
	readonly cleanups : { runId: string; verified: boolean }[] = [];
	readonly errors   : string[] = [];
	constructor(
		readonly registry : Registry,
		readonly digest   : string,
	) {}
	async record(stage: string, report: Report, manifest: Manifest) {
		const raw = await readFile(join(root, '.local/results', report.runId, report.raw), 'utf8');

		this.reports.push({
			stage,
			report,
			raw,
			profile   : manifest.profile,
			instances : manifest.ports.hydra.length,
			...(manifest.pgHa ? { pgMode: manifest.pgHa.mode, pgLossCase: manifest.pgHa.lossCase } : {}),
		});

		const entry = this.registry.rust[stage];

		if (!entry) throw new Error('p10_stage_registry_missing');

		const valid =
			'sourceStable' in report &&
			report.status === 'PASS' &&
			report.sourceStable &&
			report.sourceDigest === this.digest &&
			report.secretCanariesAbsent &&
			/^[a-f0-9]{64}$/.test(report.binarySha256);
		const checked = requiredResults(entry.required, 'testCases' in report ? report.testCases : [], entry.allowedIgnored).map((r) => ({
			...r,
			id   : `${stage}:${r.id}`,
			pass : r.pass && valid,
		}));

		this.cases.push(...checked, { id: stage, pass: valid && checked.every((r) => r.pass) });

		if (!this.cases.at(-1)!.pass) throw new Error(`p10_stage_failed:${stage}`);
	}
	bindings() {
		const allowed = new Set(this.registry.families.flatMap((f) => f.variants.map((v) => `${f.id}:${v}`)));

		for (const stored of this.reports)
			for (const row of runtimeEvidence(stored.raw)) if (!allowed.has(row.id)) this.cases.push({ id: `unregistered:${row.id}`, pass: false });

		for (const f of this.registry.families) {
			if (!f.executions?.length) throw new Error(`p10_unbound_family:${f.id}`);

			const assigned = f.executions.flatMap((e) => e.variants);

			if (assigned.toSorted().join('\n') !== f.variants.toSorted().join('\n')) throw new Error(`p10_binding_coverage:${f.id}`);
			for (const e of f.executions) {
				const ids = e.variants.map((v) => `${f.id}:${v}`);

				if (e.kind === 'preflight' || e.kind === 'gate') continue;
				if (e.kind === 'rust') {
					const matching = this.reports.filter(
						(r) =>
							r.report.target === e.target &&
							r.instances === e.instances &&
							(!e.pgMode || r.pgMode === e.pgMode) &&
							(e.pgLossCase === undefined || r.pgLossCase === e.pgLossCase) &&
							'testCases' in r.report &&
							r.report.testCases.some((c) => c.id === e.test),
					);

					if (matching.length !== 1) {
						this.cases.push(...ids.map((id) => ({ id, pass: false, details: matching.length ? 'DUPLICATE_EXECUTION' : 'MISSING_EXECUTION' })));
						continue;
					}

					const r = matching[0].report;

					this.cases.push(
						...checkBoundEvidence(
							ids,
							e.test,
							matching[0].raw,
							r.status === 'PASS' && 'sourceStable' in r && r.sourceStable && r.sourceDigest === this.digest,
						),
					);
				} else if (e.kind === 'cleanup')
					this.cases.push(...ids.map((id) => ({ id, pass: this.cleanups.length > 0 && this.cleanups.every((c) => c.verified) })));
				else if (e.kind === 'unit') {
					const m0 = this.reports.find((r) => r.stage === 'M0');
					const pass = !!m0 && 'testCases' in m0.report && m0.report.testCases.some((c) => c.id === e.test && c.status === 'PASS');

					this.cases.push(...ids.map((id) => ({ id, pass, details: 'M0 causal worker barrier, local limit2; not site-wide CPU quota' })));
				}
			}
		}
	}
	async large(runId: string) {
		const value = JSON.parse(await readFile(join(root, '.local/results', runId, 'p08-large.json'), 'utf8'));
		const memory = [value.resources, value.upload?.resources, value.verification?.resources].map(resourceEvidence);
		const pass = largeEvidence(value) && memory.every((r) => r.pass);

		this.cases.push(
			{ id: 'LARGE_EVIDENCE', pass },
			{ id: 'T10-RES-04:6g', pass, details: { memory, oracle: 'actual 6GiB, raw A/raw B/failover SHA256 and bounded credits' } },
		);
	}
	async stream(runId: string) {
		const artifact = JSON.parse(await readFile(join(root, '.local/results', runId, 'p10-stream-transfers.json'), 'utf8')) as {
			rows        : { variant: string; repeat: number; result: { pass?: boolean; resources?: { complete?: boolean } } }[];
			rawOracles? : { bytes: number; result: { pass?: boolean } }[];
			recovery?   : unknown;
		};

		for (const label of ['64m', '1g']) {
			const rows = artifact.rows.filter((r) => r.variant.includes(`-${label}-`));
			const expected = ['direct-a', 'direct-b', 'hydra2', 'hydra2-degraded'].flatMap((mode) =>
				['put', 'get'].flatMap((method) => [1, 2, 3].map((repeat) => `${mode}-${label}-${method}:${repeat}`)),
			);
			const memory = rows.filter((r) => r.variant.startsWith('hydra')).map((r) => resourceEvidence(r.result.resources));
			const pass =
				rows.length === 24 &&
				recoveryEvidence(artifact.recovery, label === '64m' ? 67108864 : 1073741824) &&
				expected.toSorted().join() ===
					rows
						.map((r) => `${r.variant}:${r.repeat}`)
						.toSorted()
						.join() &&
				memory.every((r) => r.pass) &&
				rows.every((r) => r.result.pass && r.result.resources?.complete) &&
				artifact.rawOracles?.filter((r) => r.bytes === (label === '64m' ? 67108864 : 1073741824) && r.result.pass).length === 12;

			this.cases.push({
				id: `T10-RES-04:${label}`,
				pass,
				details: { memory, oracle: '48 timed transfers plus retained independent raw replica oracles; no p99 claim from three samples' },
			});
		}
	}
	serializable() {
		return { cases: this.cases, reports: this.reports.map(({ raw, ...r }) => r), cleanups: this.cleanups, errors: this.errors };
	}
}
