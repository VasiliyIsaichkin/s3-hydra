import { expect, test } from 'bun:test';
import { createServer } from 'node:http';

import { signHeaders } from '../../checks/s3s/sigv4';
import { protocolTransport } from './protocol-wire';

test('protocol transport refuses nonlocal endpoints and preserves exact response bytes', async () => {
	expect(() => protocolTransport(new URL('https://example.org'), Buffer.from('fixture'))).toThrow('local_protocol_scope');

	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('exact') });

	try {
		const send = protocolTransport(new URL(backend.url));
		const request = signHeaders({ method: 'GET', url: backend.url, accessKey: 'synthetic-test', secretKey: 'synthetic-secret' });
		const response = await send('GET', request);

		expect(response.status).toBe(200);
		expect(response.body.toString()).toBe('exact');
	} finally {
		backend.stop(true);
	}
});

test('raw S3 request-target reaches the socket without URL path normalization', async () => {
	const backend = createServer((r, s) => s.end(r.url));
	await new Promise<void>((resolve) => backend.listen(0, '127.0.0.1', resolve));

	const address = backend.address();

	if (!address || typeof address === 'string') throw new Error('fixture_address');

	const origin = new URL(`http://127.0.0.1:${address.port}`);

	try {
		const signed = signHeaders({ method: 'GET', url: origin, accessKey: 'synthetic-test', secretKey: 'synthetic-secret' });
		const target = '/bucket/path/../raw%2B%252f?x=a%20b';
		const reply = await protocolTransport(origin)('GET', signed, undefined, false, target);

		expect(reply.body.toString()).toBe(target);
	} finally {
		await new Promise<void>((resolve) => backend.close(() => resolve()));
	}
});
