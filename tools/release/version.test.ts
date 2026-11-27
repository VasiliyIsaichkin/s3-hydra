import { expect, test } from 'bun:test';

import { bumpRelease, verifyRelease } from './version';

const files = {
	cargo    : '[package]\nname = "s3-hydra"\nversion = "0.1.0"\n',
	lock     : 'version = 4\n[[package]]\nname = "other"\nversion = "0.1.0"\n\n[[package]]\nname = "s3-hydra"\nversion = "0.1.0"\n',
	chart    : 'apiVersion: v2\nname: s3-hydra\nversion: 0.1.0\nappVersion: "v0.1.0"\n',
	manifest : '{"name":"s3-hydra-checks","version":"0.1.0"}\n',
};

test('verifies the exact tag, Rust lock and both Helm versions', () => {
	expect(verifyRelease(files, 'v0.1.0')).toBe('0.1.0');
	expect(() => verifyRelease(files, 'v0.1.1')).toThrow();
	expect(() => verifyRelease({ ...files, lock: files.lock.replace('s3-hydra', 'another-app') })).toThrow();
	expect(() => verifyRelease({ ...files, chart: files.chart.replace('appVersion: "v0.1.0"', 'appVersion: "v0.0.1"') })).toThrow();
});

test('advances SemVer in product metadata without changing a dependency', () => {
	const bumped = bumpRelease(files, '0.2.0-rc.1');

	expect(verifyRelease(bumped, 'v0.2.0-rc.1')).toBe('0.2.0-rc.1');
	expect(bumped.lock).toContain('name = "other"\nversion = "0.1.0"');
	expect(verifyRelease(bumpRelease(bumped, '0.2.0'), 'v0.2.0')).toBe('0.2.0');
});

test('rejects version reuse, rollback and tags unsuitable for OCI', () => {
	for (const value of ['latest', '20261127', 'v0.2.0', '0.1.0', '0.0.9', '01.0.0', '0.2.0-01', '0.2.0+build']) {
		expect(() => bumpRelease(files, value)).toThrow();
	}
});
