import { test, expect } from 'bun:test';

import { parseArgs } from './args';

test('P16 clients use a fresh owned geo fixture and a separate report', () => {
	expect(parseArgs(['test', '--stage', 'P16', '--profile', 'geo', '--suite', 'acceptance'])).toMatchObject({
		stage   : 'P16',
		profile : 'geo',
		suite   : 'acceptance',
	});

	expect(parseArgs(['report', '--stage', 'P16', '--run-id', crypto.randomUUID()]).stage).toBe('P16');

	for (const args of [
		['test', '--profile', 'providers', '--suite', 'acceptance'],
		['test', '--profile', 'geo'],
		['test', '--profile', 'geo', '--suite', 'acceptance', '--fixture', 's3mock'],
		['test', '--profile', 'geo', '--suite', 'acceptance', '--run-id', crypto.randomUUID()],
	])
		expect(() => parseArgs([...args, '--stage', 'P16'])).toThrow('acceptance_scope_invalid');
});
