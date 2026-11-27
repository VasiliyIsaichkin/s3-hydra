import { expect, test } from 'bun:test';

import { SemanticProxy } from './semantic';

test('native counters survive ring eviction and count all wire bytes', async () => {
	const upstream = Bun.serve({ port: 0, hostname: '127.0.0.1', fetch: async (r) => new Response(await r.text()) });
	const proxy = new SemanticProxy(upstream.url.toString());

	await proxy.listen(0);

	try {
		for (let i = 0; i < 150; i++) await (await fetch(proxy.origin + '/?partNumber=1&uploadId=x', { method: 'PUT', body: 'abcd' })).text();
		expect(proxy.events.length).toBeLessThanOrEqual(128);
		expect(proxy.counters.forwardedRequests).toBe(150);
		expect(proxy.counters.completedResponses).toBe(150);
		expect(proxy.counters.requestWireBodyBytes).toBe(600);
		expect(proxy.counters.responseBodyBytes).toBe(600);
	} finally {
		await proxy.close();
		upstream.stop(true);
	}
});

test('response barrier is reached only after backend commit and embedded Error never forwards', async () => {
	let commits = 0;

	const upstream = Bun.serve({
		port     : 0,
		hostname : '127.0.0.1',
		fetch    : () => {
			commits++;

			return new Response('done');
		},
	});
	const proxy = new SemanticProxy(upstream.url.toString());

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'response-barrier', barrier: 'committed' });

		let received = false;

		const request = fetch(proxy.origin).then(async (r) => {
			received = true;

			return r.text();
		});

		await proxy.waitReached('committed');
		expect(commits).toBe(1);
		expect(received).toBe(false);
		proxy.release('committed');
		expect(await request).toBe('done');
		proxy.arm({ kind: 'embedded-error' });

		const reply = await fetch(proxy.origin);

		expect(reply.status).toBe(200);
		expect(await reply.text()).toContain('<Code>InternalError</Code>');
		expect(commits).toBe(1);
	} finally {
		await proxy.close();
		upstream.stop(true);
	}
});
