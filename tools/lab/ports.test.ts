import { expect, test } from 'bun:test';
import { createServer } from 'node:net';

import { freePorts } from './system';

test('порты стенда выделяются из явного диапазона, отдельно от исходящих портов Windows', async () => {
	const ports = await freePorts(6);

	expect(ports.length).toBe(6);
	expect(new Set(ports).size).toBe(6);
	expect(ports.every((port) => port >= 20000 && port < 30000)).toBe(true);
});

test('restart preserves assigned ports and refuses an occupied foreign port', async () => {
	const foreign = createServer();
	await new Promise<void>((resolve) => foreign.listen(0, '127.0.0.1', resolve));

	const address = foreign.address();

	if (!address || typeof address === 'string') throw new Error('fixture_address');
	try {
		await expect(freePorts(1, [address.port])).rejects.toThrow();
	} finally {
		await new Promise<void>((resolve) => foreign.close(() => resolve()));
	}

	const assigned = await freePorts(2, [address.port]);

	expect(assigned[0]).toBe(address.port);
	expect(new Set(assigned).size).toBe(2);
});
