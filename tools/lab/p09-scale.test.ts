import { expect, test } from 'bun:test';

import { parseArgs } from './args';
import { streamOracle } from './p09-stream-oracle';
import { percentile } from './photo-http';

test('P09 exposes ordinary regression and owns its fresh acceptance lifecycle', () => {
	expect(parseArgs(['test', '--stage', 'P09', '--profile', 'site']).stage).toBe('P09');
	expect(parseArgs(['test', '--stage', 'P09', '--profile', 'site', '--suite', 'acceptance', '--seed', '909']).suite).toBe('acceptance');
	expect(() => parseArgs(['test', '--stage', 'P09', '--profile', 'smoke', '--suite', 'acceptance'])).toThrow('acceptance_scope_invalid');
});

test('bounded independent 30M stream oracle and measured percentiles are exact', () => {
	expect(streamOracle(30000000)).toEqual({ count: 30000000, sha256: 'fa301b8b115836efbfd10f15169fee107a08fcd758cbd72a84c47580394053ff' });
	expect(() => streamOracle(30000001)).toThrow('stream_oracle_count');
	expect(percentile([99, 4, 2, 1, 3], 0.5)).toBe(3);
	expect(percentile([99, 4, 2, 1, 3], 0.95)).toBe(99);
	expect(() => percentile([], 0.5)).toThrow('photo_percentile');
});
