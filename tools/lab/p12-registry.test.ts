import { expect, test } from 'bun:test';

import { p12Requirements, p12FinalResults, type P12Registry } from './p12-acceptance';

test('P12 registry binds every family to concrete proofs and rejects holes or duplicate results', async () => {
	const registry = (await Bun.file('docs/contracts/P12-acceptance-cases.json').json()) as P12Registry;

	expect(p12Requirements(registry).length).toBeGreaterThan(180);

	const duplicate = structuredClone(registry);

	duplicate.required.push(duplicate.required[0]!);
	expect(() => p12Requirements(duplicate)).toThrow('P12_registry_incomplete');

	const missing = structuredClone(registry);
	missing.families[0]!.variants[0]!.requires = ['not_registered'];

	expect(() => p12Requirements(missing)).toThrow('P12_registry_proof_missing');

	const circular = structuredClone(registry);
	circular.families[0]!.variants[0]!.requires = ['FAMILY:' + registry.families[0]!.id + ':' + registry.families[0]!.variants[0]!.name];

	expect(() => p12Requirements(circular)).toThrow('P12_registry_proof_missing');
});

test('P12 finalization derives evidence families after all guards and fails closed on every missing proof', async () => {
	const registry = (await Bun.file('docs/contracts/P12-acceptance-cases.json').json()) as P12Registry;
	const expected = p12Requirements(registry);
	const guardIds = ['SOURCE_STABILITY', 'BINARY_STABILITY', 'STATIC'];
	const leaves = expected.filter((id) => !id.startsWith('FAMILY:') && !guardIds.includes(id)).map((id) => ({ id, pass: true }));
	const guards = guardIds.map((id) => ({ id, pass: true }));
	const result = p12FinalResults(registry, leaves, guards);

	expect(result.status).toBe('phase_gate_passed');
	expect(result.cases).toHaveLength(expected.length);
	expect(result.cases.find((c) => c.id === 'FAMILY:T12-CLEANUP:evidence')?.pass).toBe(true);

	for (const denied of [...guardIds, 'MIGRATIONS', 'CANARIES', 'OWNED_CLEANUP', 'RUST:' + registry.required[0]!]) {
		const result = p12FinalResults(
			registry,
			leaves.map((c) => ({ ...c, pass: c.id !== denied })),
			guards.map((c) => ({ ...c, pass: c.id !== denied })),
		);

		expect(result.status).toBe('FAIL');
	}

	expect(() => p12FinalResults(registry, [...leaves, leaves[0]!], guards)).toThrow('P12_duplicate_or_unregistered_result');
	expect(() => p12FinalResults(registry, [...leaves, { id: 'unknown', pass: true }], guards)).toThrow('P12_duplicate_or_unregistered_result');
});
