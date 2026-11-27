import { expect, test } from 'bun:test';

import { SemanticProxy } from './semantic';

test('diagnostic events stay bounded after every append including backend callbacks', async () => {
	const upstream = Bun.serve({ port: 0, fetch: () => new Response('ok') });
	const proxy = new SemanticProxy(upstream.url.toString());

	await proxy.listen(0);

	try {
		for (let i = 0; i < 200; i++) {
			const response = await fetch(proxy.origin, { headers: { 'x-hydra-lab-call': crypto.randomUUID() } });

			await response.text();
			expect(proxy.events.length).toBeLessThanOrEqual(128);
		}
	} finally {
		await proxy.close();
		upstream.stop(true);
	}
});
