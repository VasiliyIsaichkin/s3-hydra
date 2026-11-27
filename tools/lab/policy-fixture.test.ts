import { expect, test } from 'bun:test';

import { SemanticProxy } from './semantic';

test('controlled CORS model is explicit, bounded and never proves native compatibility', async () => {
	const backend = Bun.serve({ port: 0, hostname: '127.0.0.1', fetch: () => new Response('native unsupported', { status: 501 }) });
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		const endpoint = `${proxy.origin}/test-bucket?cors`;

		expect((await fetch(endpoint)).status).toBe(501);
		proxy.configurePolicyFixture(true);
		expect((await fetch(endpoint)).status).toBe(404);

		const xml =
			'<CORSConfiguration><CORSRule><AllowedOrigin>https://shop.example.invalid</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>';

		expect((await fetch(endpoint, { method: 'PUT', body: xml })).status).toBe(200);
		expect(await (await fetch(endpoint)).text()).toBe(xml);
		expect(await (await fetch(`${proxy.origin}/test-bucket/?cors`)).text()).toBe(xml);
		expect((await fetch(`${proxy.origin}/other-bucket?cors`)).status).toBe(404);
		expect((await fetch(endpoint, { method: 'PUT', body: 'x'.repeat(65537) })).status).toBe(413);
		expect(await (await fetch(endpoint)).text()).toBe(xml);
		expect(proxy.counters.forwardedRequests).toBe(1);
		expect(proxy.counters.controlledPolicyResponses).toBeGreaterThan(0);
		proxy.configurePolicyFixture(false);
		expect((await fetch(endpoint)).status).toBe(501);
		proxy.configurePolicyFixture(true);
		expect((await fetch(endpoint)).status).toBe(404);
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});
