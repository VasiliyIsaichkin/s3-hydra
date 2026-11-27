import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { request } from 'node:https';
import { connect as tcpConnect } from 'node:net';
import { connect as tlsConnect } from 'node:tls';

export type NativeResult = { status: number; headers: Record<string, string | string[] | undefined>; size: number; sha256: string; body: string };

export async function native(
	url     : string,
	ca      : string,
	options : { method?: string; body?: AsyncIterable<Uint8Array> | string; length?: number; headers?: Record<string, string> } = {},
): Promise<NativeResult> {
	return new Promise((resolve, reject) => {
		const headers = { ...options.headers, ...(options.length === undefined ? {} : { 'content-length': String(options.length) }) };
		const client = request(url, { ca, rejectUnauthorized: true, agent: false, method: options.method ?? 'GET', headers, timeout: 15000 }, (response) => {
			const hash = createHash('sha256');
			const buffers: Buffer[] = [];

			let size = 0;

			response.on('data', (chunk: Buffer) => {
				size += chunk.length;

				hash.update(chunk);

				if (size <= 1048576) buffers.push(chunk);
			});

			response.on('error', reject);
			response.on('aborted', () => reject(new Error('native_response_aborted')));

			response.on('end', () =>
				resolve({
					status  : response.statusCode ?? 0,
					headers : response.headers,
					size,
					sha256 : hash.digest('hex'),
					body   : size <= 1048576 ? Buffer.concat(buffers).toString() : '',
				}),
			);
		});

		client.on('error', reject);
		client.on('timeout', () => client.destroy(new Error('native_timeout')));

		if (typeof options.body === 'string' || !options.body) client.end(options.body);
		else
			(async () => {
				for await (const chunk of options.body as AsyncIterable<Uint8Array>) if (!client.write(chunk)) await once(client, 'drain');
				client.end();
			})().catch((error) => {
				client.destroy();
				reject(error);
			});
	});
}

export function independentHash(seed: number, length: number): string {
	const hash = createHash('sha256');
	// Независимый scalar oracle: не вызывает bytes()/stream() тестового клиента.
	const buffer = Buffer.alloc(32768);

	for (let base = 0; base < length; base += buffer.length) {
		const count = Math.min(buffer.length, length - base);

		for (let index = 0; index < count; index++) {
			const offset = base + index;
			buffer[index] = ((seed % 256) + (offset % 256) * 17 + (Math.floor(offset / 256) % 256) * 31) % 256;
		}

		hash.update(buffer.subarray(0, count));
	}

	return hash.digest('hex');
}

export async function pgTls(port: number, ca: string, servername = 'localhost'): Promise<void> {
	await new Promise<void>((resolve, reject) => {
		const socket = tcpConnect({ host: '127.0.0.1', port });

		let connection: typeof socket = socket;

		const timer = setTimeout(() => finish(new Error('pg_tls_timeout')), 5000);
		const finish = (error?: Error) => {
			clearTimeout(timer);
			connection.destroy();

			if (error) reject(error);
			else resolve();
		};

		socket.on('error', finish);

		socket.once('connect', () => {
			const ssl = Buffer.alloc(8);

			ssl.writeInt32BE(8);
			ssl.writeInt32BE(80877103, 4);
			socket.write(ssl);
		});

		socket.once('data', (data) => {
			if (data.toString() !== 'S') {
				finish(new Error('pg_tls_refused'));

				return;
			}

			try {
				const tls = tlsConnect({ socket, ca, servername, rejectUnauthorized: true, minVersion: 'TLSv1.2' });
				connection = tls;

				tls.once('error', finish);
				tls.once('secureConnect', () => finish());
			} catch {
				finish(new Error('pg_tls_invalid_options'));
			}
		});

		socket.once('end', () => finish(new Error('pg_tls_closed')));
	});
}
