import { expect, test } from 'bun:test';

import { SemanticProxy } from './semantic';

test('controlled Complete errors preserve HTTP envelope, S3 code and retry hint', async () => {
	const upstream = Bun.serve({ port: 0, hostname: '127.0.0.1', fetch: () => new Response('unexpected backend call') });
	const proxy = new SemanticProxy(upstream.url.toString());

	await proxy.listen(0);

	try {
		for (const status of [200, 503]) {
			proxy.arm({ kind: status === 200 ? 'embedded-error' : 'status', status, errorCode: 'SlowDown', retryAfter: '3' });

			const result = await fetch(proxy.origin + '/owned?uploadId=test', { method: 'POST', body: '<CompleteMultipartUpload/>' });

			expect(result.status).toBe(status);
			expect(result.headers.get('retry-after')).toBe('3');
			expect(await result.text()).toContain('<Code>SlowDown</Code>');
			expect(proxy.events.at(-1)).toMatchObject({ event: 'controlled_xml_error', status, code: 'SlowDown' });
		}

		expect(proxy.counters.forwardedRequests).toBe(0);
		expect(() => proxy.arm({ kind: 'status', status: 403, errorCode: 'SlowDown' })).toThrow('fault_invalid');
		expect(() => proxy.arm({ kind: 'embedded-error', errorCode: 'untrusted' as 'SlowDown' })).toThrow('fault_invalid');
	} finally {
		await proxy.close();
		upstream.stop(true);
	}
});
