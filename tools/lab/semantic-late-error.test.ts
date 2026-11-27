import { expect, test } from 'bun:test';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { connect } from 'node:net';

import { abortUpstream } from './semantic';

test('late upstream failure cannot abort the next request on a reused connection', async () => {
	let first: { incoming: IncomingMessage; response: ServerResponse } | undefined;
	let sameConnection = false;

	const server = createServer((incoming, response) => {
		response.on('error', () => undefined);

		if (!first) {
			first = { incoming, response };

			response.setHeader('content-length', '5');
			response.end('first');

			return;
		}

		sameConnection = first.incoming.socket.remotePort === incoming.socket.remotePort;

		// A completed request's delayed upstream callback still holds its old
		// IncomingMessage, whose socket now carries this second HTTP request.
		abortUpstream(first.incoming, first.response);
		response.setHeader('content-length', '6');
		response.end('second');
	});

	await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

	const address = server.address();

	if (!address || typeof address === 'string') throw new Error('test_bind');

	const socket = connect(address.port, '127.0.0.1');

	try {
		const text = await new Promise<string>((resolve, reject) => {
			let received = '';
			let sentSecond = false;

			socket.setTimeout(2000, () => socket.destroy(new Error('test_timeout')));
			socket.on('error', reject);
			socket.on('close', () => resolve(received));

			socket.on('data', (chunk) => {
				received += chunk.toString();

				if (!sentSecond && received.includes('\r\n\r\nfirst')) {
					sentSecond = true;

					socket.write('GET /second HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n');
				}
			});

			socket.on('connect', () => socket.write('GET /first HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n'));
		});

		expect(sameConnection).toBe(true);
		expect(text).toContain('\r\n\r\nsecond');
	} finally {
		socket.destroy();
		server.closeAllConnections();
		await new Promise<void>((resolve) => server.close(() => resolve()));
	}
});
