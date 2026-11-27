import { expect, test } from 'bun:test';
import { join } from 'node:path';

import { root } from './model';
import type { Registry } from './p10-records';

type Execution = { kind: 'rust' | 'cleanup'; target: string; test: string; instances: number; variants: string[] };
type Family = { id: string; variants: string[]; executions?: Execution[] };

test('M1 evidence uses the canonical continuous service demo ID', async () => {
	const registry = (await Bun.file(join(root, 'docs/contracts/P10-acceptance-cases.json')).json()) as { families: Family[] };
	const family = registry.families.find((f) => f.id === 'T10-M1-01')!;
	const source = await Bun.file(join(root, 'tests/s10/m1_demo.rs')).text();

	expect(source).toContain(`T10-M1-01:${family.variants[0]}`);
});

test('final P10 registry assigns every mandatory variant once and names an implemented execution', async () => {
	const registry = (await Bun.file(join(root, 'docs/contracts/P10-acceptance-cases.json')).json()) as Registry;

	expect(registry.families).toHaveLength(55);

	for (const family of registry.families) {
		expect(family.executions?.length ?? 0, family.id).toBeGreaterThan(0);
		expect([family.target, family.test], family.id).toEqual([family.executions[0].target, family.executions[0].test]);
		expect(family.executions.flatMap((e) => e.variants).toSorted(), family.id).toEqual(family.variants.toSorted());

		for (const execution of family.executions) {
			if (execution.kind !== 'rust') continue;

			const [module, name] = execution.test.split('::');
			const source = await Bun.file(join(root, 'tests', `${execution.target}.rs`)).text();
			const declaration = [...source.matchAll(/#\[path = "([a-z0-9_/]+\.rs)"\]\s*mod ([a-z0-9_]+);/g)].find((m) => m[2] === module);

			expect(declaration, `${family.id}: ${execution.test}`).toBeDefined();
			expect(await Bun.file(join(root, 'tests', declaration![1])).text()).toContain(`async fn ${name}(`);
		}
	}

	for (const stage of [
		'P10_SITE',
		'P10_CLEANUP',
		'P10_N1_LB',
		'P10_N1_DRAIN',
		'P10_N4_LB',
		'P10_N4',
		'P10_PG_SYNC',
		'P10_PG_ASYNC',
		'P10_PG_LOSS',
		'P10_BENCH_N1',
		'P10_BENCH_N2',
		'P10_BENCH_STREAMS',
		'P10_BENCH_N4',
	])
		expect(registry.rust[stage]?.required.length, stage).toBeGreaterThan(0);
});

test('implemented P10 worker/retry/cleanup/late bindings name real tests and cover every variant', async () => {
	const registry = (await Bun.file(join(root, 'docs/contracts/P10-acceptance-cases.json')).json()) as { families: Family[] };
	const families = registry.families.filter((f) => /^T10-(WORK|SCHED|CLEAN|LATE)-/.test(f.id));

	expect(families).toHaveLength(18);

	for (const family of families) {
		expect(family.executions?.length ?? 0, family.id).toBeGreaterThan(0);

		const assigned: string[] = [];

		for (const execution of family.executions ?? []) {
			expect([2, 4]).toContain(execution.instances);
			assigned.push(...execution.variants);

			if (execution.kind === 'cleanup') {
				expect(execution.test).toBe('cleanupEvidence');
				expect(await Bun.file(join(root, 'tools/lab/cleanup-evidence.ts')).text()).toContain('export async function cleanupEvidence(');
				continue;
			}

			expect(execution.target).toMatch(/^s10_[a-z_]+$/);
			expect(execution.test).toMatch(/^[a-z_]+::t10_[a-z0-9_]+$/);

			const [module, name] = execution.test.split('::');
			const source = await Bun.file(join(root, 'tests', `${execution.target}.rs`)).text();
			const declaration = [...source.matchAll(/#\[path = "([a-z0-9_/]+\.rs)"\]\s*mod ([a-z_]+);/g)].find((m) => m[2] === module);

			expect(declaration, `${family.id}: ${execution.test}`).toBeDefined();
			expect(await Bun.file(join(root, 'tests', declaration![1])).text()).toContain(`async fn ${name}(`);
		}

		expect(assigned.toSorted(), family.id).toEqual(family.variants.toSorted());
	}
});
