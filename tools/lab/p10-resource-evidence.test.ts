import { expect, test } from 'bun:test';

import { recoveryEvidence, resourceEvidence } from './p10-resource-evidence';

function resources(growth = 33554432) {
	return {
		complete       : true,
		errors         : [],
		processRecords : [{ pid: 1 }, { pid: 2 }],
		samples        : [0, growth].map((extra) => ({
			processes : [1, 2].map((Id) => ({ Id, WorkingSet64: 100000000 + extra / 2, PeakWorkingSet64: 110000000 + extra / 2 })),
			credits   : [1, 2].map(() => ({ s3_hydra_body_credit_limit_bytes: 67108864 })),
		})),
	};
}

test('stream recovery evidence requires each measured mode and repeat with an explicit start boundary', () => {
	const rows = ['hydra2', 'hydra2-degraded'].flatMap((endpoint) =>
		[1, 2, 3].map((repeat) => ({ endpoint, repeat, bytes: 1073741824, waitMs: repeat, after: endpoint === 'hydra2' ? 'get_response' : 'restore_b' })),
	);

	expect(recoveryEvidence(rows, 1073741824)).toBe(true);
	expect(recoveryEvidence(rows.slice(1), 1073741824)).toBe(false);
	expect(recoveryEvidence([...rows.slice(1), rows[1]], 1073741824)).toBe(false);

	expect(
		recoveryEvidence(
			rows.map((r) => ({ ...r, waitMs: -1 })),
			1073741824,
		),
	).toBe(false);

	expect(recoveryEvidence(rows, 67108864)).toBe(false);
});

test('large resource evidence reports RSS growth independently of body credits', () => {
	expect(resourceEvidence(resources())).toMatchObject({ pass: true, growthBytes: 33554432, growthAllowanceBytes: 268435456 });
	expect(resourceEvidence(resources(1073741824)).pass).toBe(false);
});

test('missing samples, incomplete ownership and invalid RSS cannot pass resource evidence', () => {
	for (const change of [
		(r: ReturnType<typeof resources>) => {
			r.samples = [];
		},
		(r: ReturnType<typeof resources>) => {
			r.processRecords = [{ pid: 3 }];
		},
		(r: ReturnType<typeof resources>) => {
			r.samples[0].processes[0].WorkingSet64 = -1;
		},
		(r: ReturnType<typeof resources>) => {
			r.complete = false;
		},
	]) {
		const value = resources();

		change(value);
		expect(resourceEvidence(value).pass).toBe(false);
	}
});
