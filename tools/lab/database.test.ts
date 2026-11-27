import { expect, test } from 'bun:test';

import { parseArgs } from './args';

test('P02 state suite has an explicit runner stage', () => {
	expect(parseArgs(['test', '--stage', 'P02', '--profile', 'smoke']).stage).toBe('P02');
	expect(parseArgs(['report', '--stage', 'P02']).stage).toBe('P02');
	expect(parseArgs(['test', '--stage', 'P03']).stage).toBe('P03');
	expect(parseArgs(['test', '--stage', 'P04', '--profile', 'providers']).stage).toBe('P04');
	expect(parseArgs(['test', '--stage', 'P05']).stage).toBe('P05');
	expect(() => parseArgs(['test', '--stage', 'P99'])).toThrow('stage_unavailable');
});
