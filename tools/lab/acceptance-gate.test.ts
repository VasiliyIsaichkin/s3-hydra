import { expect, test } from 'bun:test';

import { phaseStatus, testCases, requiredResults, nativeResults, largeEvidence } from './acceptance-gate';

test('large gate rejects missing independent full copy oracles', () => {
	const value: any = {
		resources : { complete: true },
		bytes     : 6442450944,
		upload    : {
			parts                   : 768,
			partSize                : 8388608,
			clientConcurrency       : 2,
			generatorChunkBytes     : 65536,
			beforeFaultNativeBParts : 752,
			faultAtPart             : 753,
			expectedSha             : 'a'.repeat(64),
			resources               : { complete: true },
		},
		verification: {
			raw: [
				{ bytes: 6442450944, sha256: 'a'.repeat(64) },
				{ bytes: 6442450944, sha256: 'a'.repeat(64) },
			],
			failover  : { bytes: 6442450944, sha256: 'a'.repeat(64) },
			resources : { complete: true },
		},
	};

	expect(largeEvidence(value)).toBe(true);

	for (const mutate of [
		(v: any) => delete v.resources,
		(v: any) => delete v.upload.expectedSha,
		(v: any) => v.verification.raw.pop(),
		(v: any) => v.verification.failover.bytes--,
		(v: any) => (v.upload.beforeFaultNativeBParts = 37),
	]) {
		const broken = structuredClone(value);

		mutate(broken);
		expect(largeEvidence(broken)).toBe(false);
	}
});

test('mandatory registry rejects missing duplicate ignored and extra cases', () => {
	const required = ['critical'];

	for (const actual of [
		[],
		[{ id: 'critical', status: 'IGNORED' }],
		[
			{ id: 'critical', status: 'PASS' },
			{ id: 'critical', status: 'PASS' },
		],
		[
			{ id: 'critical', status: 'PASS' },
			{ id: 'unregistered', status: 'PASS' },
		],
	] as const)
		expect(requiredResults(required, [...actual], []).every((r) => r.pass)).toBe(false);

	expect(
		requiredResults(
			required,
			[
				{ id: 'critical', status: 'PASS' },
				{ id: 'helper', status: 'IGNORED' },
			],
			['helper'],
		).every((r) => r.pass),
	).toBe(true);
});

test('native matrix requires exact unique form/source coverage rather than row count', () => {
	const forms = [{ algorithm: 'SHA256', type: 'COMPOSITE' }];
	const a = { algorithm: 'SHA256', type: 'COMPOSITE', source: 'a', state: 'supported', cleanup: 'clean' };
	const b = { ...a, source: 'b', state: 'unsupported' };

	expect(nativeResults(forms, [a, b]).every((r) => r.pass)).toBe(true);

	for (const rows of [
		[a, a],
		[a, b, { ...b }],
		[a, { ...b, type: 'FULL_OBJECT' }],
		[a, { ...b, state: 'unknown' }],
	])
		expect(nativeResults(forms, rows).every((r) => r.pass)).toBe(false);
});

import { parseArgs } from './args';

test('acceptance requires P08 site and owns fresh lifecycle', () => {
	expect(parseArgs(['test', '--stage', 'P08', '--profile', 'site', '--suite', 'acceptance', '--seed', '808']).suite).toBe('acceptance');

	for (const argv of [
		['test', '--stage', 'P07', '--profile', 'site', '--suite', 'acceptance'],
		['test', '--stage', 'P08', '--profile', 'smoke', '--suite', 'acceptance'],
	])
		expect(() => parseArgs(argv)).toThrow();
});

test('tests passing cannot close phase until cleanup, provenance and every mandatory case are proved', () => {
	const checks = [{ id: 'large', pass: true }];

	expect(phaseStatus(['large'], checks, false, true)).toBe('tests_passed');
	expect(phaseStatus(['large'], checks, true, true)).toBe('phase_gate_passed');
	expect(phaseStatus(['large', 'missing'], checks, true, true)).toBe('FAIL');
	expect(phaseStatus(['large'], checks, true, false)).toBe('FAIL');
});

test('single threaded Rust test parser preserves printed protocol results', () => {
	expect(testCases('test a::first ... ok\ntest a::protocol ... protocol: {}\nok\ntest a::bad ... FAILED\n')).toEqual([
		{ id: 'a::first', status: 'PASS' },
		{ id: 'a::protocol', status: 'PASS' },
		{ id: 'a::bad', status: 'FAIL' },
	]);
});
