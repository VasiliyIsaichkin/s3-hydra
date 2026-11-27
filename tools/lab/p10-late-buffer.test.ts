import { expect, test } from 'bun:test';
import { request } from 'node:http';

import { SemanticProxy } from './semantic';

test('late-effect fixture finishes an owned bounded request after its caller disappears', async () => {
	let commits = 0;
	let completed!: () => void;

	const done = new Promise<void>((resolve) => (completed = resolve));
	const backend = Bun.serve({
		hostname : '127.0.0.1',
		port     : 0,
		async fetch(r) {
			expect(await r.text()).toBe('known-bounded-body');
			commits++;
			completed();

			return new Response('done');
		},
	});
	const proxy = new SemanticProxy(backend.url.toString());

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'buffered-late', method: 'PUT', path: '/bucket/key', barrier: 'late' });

		const req = request(proxy.origin + '/bucket/key', { method: 'PUT', headers: { 'content-length': 18 } });

		req.on('error', () => {});
		req.end('known-bounded-body');
		await proxy.waitReached('late');
		expect(commits).toBe(0);
		req.destroy();
		proxy.release('late');
		await Promise.race([done, new Promise<never>((_, reject) => setTimeout(() => reject(new Error('late_native_missing')), 2000))]);
		expect(commits).toBe(1);
	} finally {
		proxy.clear();
		await proxy.close();
		await backend.stop(true);
	}
});
