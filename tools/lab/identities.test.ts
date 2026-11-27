import { expect, test } from 'bun:test';

import { identities } from './system';

test('ownership history reads one native process snapshot for repeated identities', async () => {
	const result = await identities([process.pid, process.pid, 2147483646]);

	expect(result.size).toBe(1);
	expect(result.get(process.pid)?.executable?.toLowerCase()).toBe(process.execPath.toLowerCase());
	expect(result.get(process.pid)?.startedAt).toBeTruthy();
	await expect(identities([0])).rejects.toThrow();
});
