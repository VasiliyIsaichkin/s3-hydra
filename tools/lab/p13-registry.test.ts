import { expect, test } from 'bun:test';

import { parseArgs } from './args';
import { p13Requirements, p13FinalResults, type P13Registry } from './p13-results';

test('P13 accepts only a fresh owned geo acceptance lifecycle', () => {
	expect(parseArgs(['test', '--stage', 'P13', '--profile', 'geo', '--suite', 'acceptance', '--seed', '1313'])).toMatchObject({
		stage   : 'P13',
		profile : 'geo',
		suite   : 'acceptance',
		seed    : 1313,
	});

	for (const args of [
		['test', '--stage', 'P13', '--profile', 'site', '--suite', 'acceptance'],
		['test', '--stage', 'P13', '--profile', 'geo', '--suite', 'acceptance', '--run-id', crypto.randomUUID()],
		['test', '--stage', 'P13', '--profile', 'geo', '--suite', 'acceptance', '--fixture', 's3mock'],
	])
		expect(() => parseArgs(args)).toThrow('acceptance_scope_invalid');
});

test('P13 phase gate fails closed on a missing runtime proof, failed guard or duplicate evidence', async () => {
	const registry = (await Bun.file('docs/contracts/P13-acceptance-cases.json').json()) as P13Registry;

	expect(p13Requirements(registry)).toHaveLength(69);

	const leaves = [...new Set(Object.values(registry.proofs).flat())].map((id) => ({ id, pass: true }));

	expect(p13FinalResults(registry, leaves).status).toBe('phase_gate_passed');

	for (const leaf of leaves) {
		expect(
			p13FinalResults(
				registry,
				leaves.filter((v) => v.id !== leaf.id),
			).status,
		).toBe('FAIL');

		expect(
			p13FinalResults(
				registry,
				leaves.map((v) => ({ ...v, pass: v.id !== leaf.id })),
			).status,
		).toBe('FAIL');
	}

	expect(() => p13FinalResults(registry, [...leaves, leaves[0]!])).toThrow('P13_duplicate_evidence');
	expect(() => p13FinalResults(registry, [...leaves, { id: 'unregistered', pass: true }])).toThrow('P13_unregistered_evidence');

	const changed = structuredClone(registry);
	delete changed.proofs[changed.required[0]!];
	expect(() => p13Requirements(changed)).toThrow('P13_proof_registry_incomplete');

	const missingPeer = structuredClone(registry);
	missingPeer.peerRegression = [];

	expect(() => p13Requirements(missingPeer)).toThrow('P13_peer_regression_registry_incomplete');
});
