import { expect, test } from 'bun:test';

import { SemanticProxy } from './semantic';

test('a body barrier exposes the exact prefix before holding the remaining response', async () => {
	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('prefix-tail') });
	const proxy = new SemanticProxy(backend.url.toString());

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'response-body-barrier', afterBytes: 6, method: 'GET', path: '/bucket/key', barrier: 'body' });

		const response = await fetch(proxy.origin + '/bucket/key');
		const reader = response.body!.getReader();
		const first = await reader.read();

		expect(Buffer.from(first.value!).toString()).toBe('prefix');
		await proxy.waitReached('body');
		proxy.release('body');

		const rest: Uint8Array[] = [];

		for (;;) {
			const next = await reader.read();

			if (next.done) break;
			rest.push(next.value);
		}

		expect(Buffer.concat(rest).toString()).toBe('-tail');
	} finally {
		proxy.clear();
		await proxy.close();
		await backend.stop(true);
	}
});
