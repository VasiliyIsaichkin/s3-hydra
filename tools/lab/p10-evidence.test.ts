import { expect, test } from 'bun:test';

import { checkBoundEvidence, runtimeEvidence } from './p10-evidence';
import { assertSecretOutputAbsent } from './secret-output';

const raw = 'test module::case ... p10_evidence: {"pass":true,"variants":[{"id":"T10-X:one","pass":true}]}\nok\n';

test('P10 binds actual evidence to the real test and rejects missing, duplicate, wrong-test and unstable runs', () => {
	expect(runtimeEvidence(raw)).toEqual([{ id: 'T10-X:one', pass: true, test: 'module::case' }]);
	expect(checkBoundEvidence(['T10-X:one'], 'module::case', raw, true)).toEqual([{ id: 'T10-X:one', pass: true, details: 'PASS' }]);

	for (const [testName, output, valid] of [
		['module::other', raw, true],
		['module::case', raw + raw, true],
		['module::case', '', true],
		['module::case', raw, false],
	] as const)
		expect(checkBoundEvidence(['T10-X:one'], testName, output, valid).some((r) => !r.pass)).toBe(true);
});

test('the actual output checker rejects a canary without returning its value', () => {
	expect(() => assertSecretOutputAbsent('safe', ['synthetic-canary'])).not.toThrow();
	expect(() => assertSecretOutputAbsent('synthetic-canary', ['synthetic-canary'])).toThrow('data_output_secret_leak');
});
