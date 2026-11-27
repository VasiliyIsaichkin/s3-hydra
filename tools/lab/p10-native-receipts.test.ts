import { expect, test } from 'bun:test';

import { SemanticProxy } from './semantic';

test('lost Create reply retains a bounded independent exact-ID journal before disconnect', async () => {
	let saved: unknown;

	const backend = Bun.serve({
		hostname : '127.0.0.1',
		port     : 0,
		fetch    : () =>
			new Response('<InitiateMultipartUploadResult><UploadId>own-id&amp;1</UploadId></InitiateMultipartUploadResult>', {
				headers: { 'content-type': 'application/xml' },
			}),
	});
	const proxy = new SemanticProxy(backend.url.toString(), {
		persistReceipts: async (entries) => {
			saved = structuredClone(entries);
		},
	});

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'lost-response-after-commit', method: 'POST', path: '/owned/key', queryKey: 'uploads' });
		await expect(fetch(proxy.origin + '/owned/key?uploads=', { method: 'POST' })).rejects.toThrow();
		expect(proxy.createReceipts.read()).toEqual({ journaledThrough: 1, entries: [{ sequence: 1, path: '/owned/key', uploadId: 'own-id&1', status: 200 }] });
		expect(saved).toEqual(proxy.createReceipts.read().entries);
		expect(proxy.events.some((e) => e.event === 'backend_committed_reply_lost')).toBe(true);
	} finally {
		await proxy.close();
		backend.stop(true);
	}
});

test('condition bypass fixture requires keys and re-signs the modified request', async () => {
	const backend = Bun.serve({
		hostname : '127.0.0.1',
		port     : 0,
		async fetch(r) {
			expect(r.headers.has('if-match')).toBe(false);
			expect(r.headers.get('authorization')).toContain('Credential=synthetic-access/');
			expect(r.headers.get('authorization')).not.toBe('original-signature');
			expect(await r.text()).toBe('owned-body');

			return new Response('done');
		},
	});
	const plain = new SemanticProxy(backend.url.toString());

	expect(() => plain.arm({ kind: 'buffered-late', barrier: 'invalid', method: 'PUT', ignoreDestinationCondition: true })).toThrow('fault_invalid');

	const proxy = new SemanticProxy(backend.url.toString(), { fixtureKeys: { accessKey: 'synthetic-access', secretKey: 'synthetic-key' } });

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'buffered-late', barrier: 'condition', method: 'PUT', ignoreDestinationCondition: true });

		const pending = fetch(proxy.origin + '/owned/key', {
			method  : 'PUT',
			headers : { 'if-match': '"other"', authorization: 'original-signature' },
			body    : 'owned-body',
		});

		await proxy.waitReached('condition');
		proxy.release('condition');
		expect(await (await pending).text()).toBe('done');
		expect(proxy.events.some((e) => e.event === 'condition_ignored_with_valid_resign')).toBe(true);
	} finally {
		await proxy.close();
		backend.stop(true);
	}
});
