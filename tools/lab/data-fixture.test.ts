import { expect, test } from 'bun:test';
import { createServer } from 'node:http';

import { initializeFixtureBucket } from './data-fixture';

test('local idempotent fixture init tolerates transient 503 after health readiness', async () => {
	let calls = 0;

	const server = createServer((request, response) => {
		request.resume();
		calls++;
		response.writeHead(calls < 3 ? 503 : 200);
		response.end(calls < 3 ? '<Error><Code>ServerNotInitialized</Code></Error>' : '');
	});

	await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

	try {
		const address = server.address();

		if (!address || typeof address === 'string') throw new Error('test_bind_failed');
		await initializeFixtureBucket(`http://127.0.0.1:${address.port}/local-a`, 'synthetic-fixture-key', 'synthetic-fixture-secret');
		expect(calls).toBe(3);
	} finally {
		server.closeAllConnections();
		await new Promise<void>((resolve) => server.close(() => resolve()));
	}
});

test('fixture init does not retry permanent auth rejection', async () => {
	let calls = 0;

	const server = createServer((request, response) => {
		request.resume();
		calls++;
		response.writeHead(403);
		response.end();
	});

	await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

	try {
		const address = server.address();

		if (!address || typeof address === 'string') throw new Error('test_bind_failed');

		await expect(initializeFixtureBucket(`http://127.0.0.1:${address.port}/local-a`, 'synthetic-fixture-key', 'synthetic-fixture-secret')).rejects.toThrow(
			'fixture_bucket_init_failed:403',
		);

		expect(calls).toBe(1);
	} finally {
		server.closeAllConnections();
		await new Promise<void>((resolve) => server.close(() => resolve()));
	}
});
