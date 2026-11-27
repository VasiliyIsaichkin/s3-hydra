import { expect, test } from 'bun:test';

import { reviewedNpm } from './p10-dependencies';

test('dependency review accepts only the exact restricted advisory and rejects unknown, missing and failed audits', () => {
	const audits = ['.', 'tools/contracts', 'tools/formatter'].map((cwd) => ({ cwd, exitCode: 0, stdout: '{}', stderr: '' }));

	expect(reviewedNpm(audits)).toBe(true);

	const known = structuredClone(audits);

	known[1] = {
		...known[1],
		exitCode : 1,
		stdout   : JSON.stringify({ minimatch: [{ url: 'https://github.com/advisories/GHSA-g3hv-75wg-m249', severity: 'moderate' }] }),
	};

	expect(reviewedNpm(known)).toBe(true);
	expect(reviewedNpm(known.slice(1))).toBe(false);
	expect(reviewedNpm(known.map((a) => ({ ...a, stdout: a.stdout.replace('moderate', 'critical') })))).toBe(false);
	expect(reviewedNpm(known.map((a) => ({ ...a, stdout: a.stdout.replace('g3hv-75wg-m249', 'unknown') })))).toBe(false);
	expect(reviewedNpm([{ ...known[0], exitCode: 1 }, ...known.slice(1)])).toBe(false);
});
