import { expect, test } from 'bun:test';

import { SemanticProxy } from './semantic';

test('P09 barrier isolates full repair GET from version-presence Range and counts only the watched Key', async () => {
	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('known-bytes') });
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'barrier', method: 'GET', path: '/bucket/key', range: 'absent', barrier: 'repair' });
		expect(await (await fetch(`${proxy.origin}/bucket/key`, { headers: { Range: 'bytes=0-0' } })).text()).toBe('known-bytes');

		const full = fetch(`${proxy.origin}/bucket/key`);

		await proxy.waitReached('repair');
		await fetch(`${proxy.origin}/bucket/other`, { method: 'PUT', body: 'other' });
		expect(proxy.counters.watchedPaths['/bucket/key'].PUT ?? 0).toBe(0);
		proxy.release('repair');
		expect(await (await full).text()).toBe('known-bytes');
		expect(proxy.counters.watchedPaths['/bucket/key'].GET).toBe(2);
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});
