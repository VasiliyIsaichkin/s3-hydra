import { expect, test } from 'bun:test';
import { request as httpRequest, createServer } from 'node:http';

import { SemanticProxy } from './semantic';

test('fixture proxy preserves exact S3 request target including dot segments', async () => {
	const backend = createServer((incoming, response) => response.end(incoming.url));
	await new Promise<void>((resolve) => backend.listen(0, '127.0.0.1', resolve));

	const address = backend.address();

	if (!address || typeof address === 'string') throw new Error('test_bind');

	const proxy = new SemanticProxy(`http://127.0.0.1:${address.port}`);

	await proxy.listen(0);

	const origin = new URL(proxy.origin);
	const path = '/local-a/raw//../%2F%25+key?x=%2B';

	try {
		const actual = await new Promise<string>((resolve, reject) => {
			const request = httpRequest({ hostname: origin.hostname, port: origin.port, path, agent: false }, (response) => {
				const chunks: Buffer[] = [];

				response.on('data', (chunk) => chunks.push(chunk));
				response.on('end', () => resolve(Buffer.concat(chunks).toString()));
			});

			request.on('error', reject);
			request.end();
		});

		expect(actual).toBe(path);
	} finally {
		await proxy.close();
		await new Promise<void>((resolve) => backend.close(() => resolve()));
	}
});

function once(url: string, method = 'GET', body?: string, keepAlive = false): Promise<number> {
	return new Promise((resolve, reject) => {
		const request = httpRequest(url, { method, agent: false, headers: { connection: keepAlive ? 'keep-alive' : 'close' } }, (response) => {
			response.resume();
			response.on('end', () => resolve(response.statusCode!));
		});

		request.on('error', reject);
		request.end(body);
	});
}

test('native method totals include bucket settings that are not object PUT operations', async () => {
	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('ok') });
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		for (const method of ['GET', 'PUT', 'POST', 'DELETE']) await once(proxy.origin + '/owned?versioning', method);

		const counters = proxy.counters as unknown as { methods: Record<string, number> };

		expect(counters.methods).toEqual({ GET: 1, HEAD: 0, PUT: 1, POST: 1, DELETE: 1, PATCH: 0, OPTIONS: 0, OTHER: 0 });
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});

test('status fault delivers bounded Retry-After without reaching the backend', async () => {
	let calls = 0;

	const backend = Bun.serve({
		hostname : '127.0.0.1',
		port     : 0,
		fetch    : () => {
			calls++;

			return new Response('ok');
		},
	});
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		const fault = { kind: 'status' as const, status: 429, retryAfter: '3' };

		proxy.arm(fault);

		const result = await fetch(proxy.origin);

		expect(result.status).toBe(429);
		expect(result.headers.get('retry-after')).toBe('3');
		expect(calls).toBe(0);
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});

test('body reset fault sends a known prefix and breaks the HTTP stream', async () => {
	const payload = Buffer.alloc(2 * 1048576, 0x51);
	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response(payload) });
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'reset-body', afterBytes: 131071 });

		const result = await new Promise<{ received: number; failed: boolean }>((resolve) => {
			let received = 0;

			const req = httpRequest(proxy.origin, { agent: false }, (response) => {
				response.on('data', (chunk: Buffer) => {
					received += chunk.length;

					expect(chunk.every((v) => v === 0x51)).toBe(true);
				});

				response.on('end', () => resolve({ received, failed: false }));
				response.on('aborted', () => resolve({ received, failed: true }));
			});

			req.on('error', () => resolve({ received, failed: true }));
			req.end();
		});

		expect(result).toEqual({ received: 131071, failed: true });
		expect(proxy.events.some((e) => e.event === 'response_body_reset')).toBe(true);
		expect((await (await fetch(proxy.origin)).arrayBuffer()).byteLength).toBe(payload.length);
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});

test('version listing fixture adaptation preserves standard XML and fixes only legacy root', async () => {
	for (const root of ['ListVersionsResult', 'ListBucketResult']) {
		const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response(`<${root}><Version><Key>own</Key></Version></${root}>`) });
		const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

		await proxy.listen(0);

		try {
			expect(await (await fetch(`${proxy.origin}/bucket?versions`)).text()).toBe(
				'<ListVersionsResult><Version><Key>own</Key></Version></ListVersionsResult>',
			);
		} finally {
			await proxy.close();
			await backend.stop(true);
		}
	}
});

test('fixture faults can be disarmed even when the barrier was never reached', async () => {
	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('ok') });
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'barrier', barrier: 'unreached' });
		proxy.clear();
		proxy.arm({ kind: 'status', status: 403 });
		expect(await once(proxy.origin)).toBe(403);
		proxy.arm({ kind: 'barrier', barrier: 'active' });

		const pending = once(proxy.origin);

		await proxy.waitReached('active');
		proxy.clear();
		expect(await pending).toBe(200);
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});

test('multipart fault selects Complete without catching Create on the same Key', async () => {
	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('ok') });
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'status', status: 503, method: 'POST', path: '/local-a/key', queryKey: 'uploadId' });
		expect(await once(`${proxy.origin}/local-a/key?uploads`, 'POST')).toBe(200);
		expect(await once(`${proxy.origin}/local-a/key?uploadId=own-upload`, 'POST')).toBe(503);
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});

test('multipart fault selects the requested part number', async () => {
	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('ok') });
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'status', status: 503, method: 'PUT', queryKey: 'partNumber', queryValue: '2' });
		expect(await once(`${proxy.origin}/bucket/key?partNumber=1&uploadId=own`, 'PUT')).toBe(200);
		expect(await once(`${proxy.origin}/bucket/key?partNumber=2&uploadId=own`, 'PUT')).toBe(503);
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});

test('response override preserves body while changing only allowed response facts', async () => {
	const backend = Bun.serve({
		hostname : '127.0.0.1',
		port     : 0,
		fetch    : () => new Response('range-data', { status: 206, headers: { 'content-range': 'bytes 1-10/20', etag: '"original"' } }),
	});
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	try {
		proxy.arm({ kind: 'response-override', responseStatus: 200, responseHeaders: { etag: '"changed"' } });

		const response = await fetch(proxy.origin);

		expect(response.status).toBe(200);
		expect(response.headers.get('etag')).toBe('"changed"');
		expect(await response.text()).toBe('range-data');
		proxy.arm({ kind: 'response-override', responseHeaders: { 'last-modified': 'Wed, 28 Oct 2026 12:00:00 GMT' } });

		const dated = await fetch(proxy.origin);

		expect(dated.headers.get('last-modified')).toBe('Wed, 28 Oct 2026 12:00:00 GMT');
		expect(await dated.text()).toBe('range-data');
		expect(() => proxy.arm({ kind: 'response-override', responseHeaders: { authorization: 'forbidden' } })).toThrow('fault_invalid');
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});

test('semantic proxy: барьер, ошибки, ignored conditions, stale LIST, corruption и lost reply', async () => {
	let stored = 'old';
	let lastHost = '';

	const backend = Bun.serve({
		hostname : '127.0.0.1',
		port     : 0,
		async fetch(request) {
			lastHost = request.headers.get('host') ?? '';

			const url = new URL(request.url);

			if (request.method === 'PUT') {
				if (request.headers.get('if-match') === 'wrong') return new Response('condition', { status: 412 });
				stored = await request.text();
			}

			if (url.searchParams.has('list-type')) return new Response(`<List>${stored}</List>`);
			return new Response(stored);
		},
	});
	const proxy = new SemanticProxy(`http://127.0.0.1:${backend.port}`);

	await proxy.listen(0);

	const url = proxy.origin + '/local-a/key';

	try {
		proxy.arm({ kind: 'barrier', barrier: 'arrived' });

		let completed = false;

		const pending = fetch(url).then(async (r) => {
			completed = true;

			return r.text();
		});

		await proxy.waitReached('arrived');
		expect(completed).toBe(false);
		proxy.release('arrived');
		expect(await pending).toBe('old');

		for (const status of [403, 429, 503]) {
			proxy.arm({ kind: 'status', status });
			expect((await fetch(url)).status).toBe(status);
		}

		expect((await fetch(url, { method: 'PUT', headers: { 'if-match': 'wrong' }, body: 'new' })).status).toBe(412);
		proxy.arm({ kind: 'ignored-condition' });
		expect((await fetch(url, { method: 'PUT', headers: { 'if-match': 'wrong' }, body: 'new' })).status).toBe(200);
		await (await fetch(proxy.origin + '/local-a?list-type=2')).text();
		await fetch(url, { method: 'PUT', body: 'newer' });
		proxy.arm({ kind: 'stale-list' });
		expect(await (await fetch(proxy.origin + '/local-a?list-type=2')).text()).toBe('<List>new</List>');
		proxy.arm({ kind: 'corrupt-response' });
		expect(await (await fetch(url)).text()).not.toBe('newer');
		proxy.arm({ kind: 'lost-response-after-commit' });
		await expect(once(url, 'PUT', 'committed')).rejects.toThrow();
		expect(stored).toBe('committed');
		expect(await (await fetch(url)).text()).toBe('committed');
		proxy.arm({ kind: 'lost-response-after-commit' });
		await expect(once(url, 'PUT', 'committed-keepalive', true)).rejects.toThrow();
		expect(stored).toBe('committed-keepalive');
		expect(lastHost).toBe(new URL(proxy.origin).host);
		proxy.arm({ kind: 'reset' });
		await expect(once(url)).rejects.toThrow();
		proxy.arm({ kind: 'reset' });
		await expect(once(url, 'PUT', 'reset', true)).rejects.toThrow();
		expect(proxy.events.some((event) => event.event === 'backend_committed_reply_lost')).toBe(true);
	} finally {
		await proxy.close();
		await backend.stop(true);
	}
});

test('async upstream failure разрывает raw keep-alive socket без default200', async () => {
	const backend = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => new Response('unused') });
	const origin = `http://127.0.0.1:${backend.port}`;

	await backend.stop(true);

	const proxy = new SemanticProxy(origin);

	await proxy.listen(0);

	try {
		await expect(once(proxy.origin + '/own', 'PUT', 'body', true)).rejects.toThrow();
	} finally {
		await proxy.close();
	}
});
