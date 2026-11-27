import { expect, test } from 'bun:test';
import { createHash } from 'node:crypto';

import { benchmarkErrorCode, repeatedHash } from './benchmark-http';
import { benchmarkWindows, isBenchmarkWindow } from './p10-benchmark-plan';
import { photoHttp } from './photo-http';

test('benchmark seeded hash covers partial generator chunks without buffering the object', () => {
	for (const size of [0, 1, 65535, 65536, 65537]) expect(repeatedHash(size, 37)).toBe(createHash('sha256').update(Buffer.alloc(size, 37)).digest('hex'));
	expect(() => repeatedHash(-1, 37)).toThrow();
});

test('benchmark S3 error codes retain known failures without exposing response messages or untrusted codes', () => {
	expect(benchmarkErrorCode('<Error><Code>OperationAborted</Code><Message>private diagnostic body</Message></Error>')).toBe('OperationAborted');
	expect(benchmarkErrorCode('<Error><Code>SlowDown</Code></Error>')).toBe('SlowDown');
	expect(benchmarkErrorCode('<Error><Code>ServiceUnavailable</Code></Error>')).toBe('ServiceUnavailable');
	expect(benchmarkErrorCode('<Error><Code>SyntheticSecretCanary</Code></Error>')).toBe('UnclassifiedS3Error');
	expect(benchmarkErrorCode('<html>private diagnostic body</html>')).toBe('UnclassifiedS3Error');
	expect(benchmarkErrorCode('<Code>OperationAbortedNotARealCode</Code>')).toBe('UnclassifiedS3Error');
});

test('P10 declares all 105 timed windows with three complete repeats and fixed measurement protocol', () => {
	const windows = benchmarkWindows();

	expect(windows).toHaveLength(105);

	for (const [family, count] of [
		['T10-BENCH-01', 60],
		['T10-BENCH-02', 24],
		['T10-BENCH-04', 9],
		['T10-BENCH-05', 12],
	] as const)
		expect(windows.filter((w) => w.family === family)).toHaveLength(count);

	expect(windows.every((w) => w.warmupMs === 10000 && w.measurementMs === 60000)).toBe(true);
	expect(new Set(windows.map((w) => `${w.family}:${w.variant}:${w.repeat}`)).size).toBe(105);
});

test('window validation survives JSON field reordering and rejects a shortened or extra-field protocol', () => {
	const window = benchmarkWindows()[0];
	const reordered = Object.fromEntries(Object.entries(window).reverse());

	expect(isBenchmarkWindow(reordered)).toBe(true);
	expect(isBenchmarkWindow({ ...window, measurementMs: 1 })).toBe(false);
	expect(isBenchmarkWindow({ ...window, arbitrary: 1 })).toBe(false);
});

test('the shared independent photo client supports C1 and C8 benchmark controls', () => {
	for (const concurrency of [1, 8]) {
		const client = photoHttp(
			Buffer.alloc(0),
			{ url: new URL('https://localhost:1/bucket/key'), access: 'synthetic', secret: 'synthetic', size: 4096, byte: 37 },
			concurrency,
		);

		client.close();
	}
});
