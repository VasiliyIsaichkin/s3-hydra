import { Agent, request } from 'node:http';
import { connect, constants } from 'node:http2';

import { signHeaders } from '../../checks/s3s/sigv4';

export function openStream(input: { origin: string; path: string; access: string; secret: string; h2: boolean; range?: string }) {
	const signed = signHeaders({
		method    : 'GET',
		url       : input.origin + input.path,
		accessKey : input.access,
		secretKey : input.secret,
		headers   : input.range ? { range: input.range } : {},
	});

	let firstResolve!: () => void, firstReject!: (error: Error) => void;

	const first = new Promise<void>((resolve, reject) => {
		firstResolve = resolve;
		firstReject = reject;
	});

	let cancel = () => {};
	let close = () => {};
	let probe = async () => {};

	const head = signHeaders({ method: 'HEAD', url: input.origin + input.path, accessKey: input.access, secretKey: input.secret });

	const done = new Promise<{ status: number; body: Buffer }>((resolve, reject) => {
		const chunks: Buffer[] = [];

		let size = 0;

		const fail = (error: Error) => {
			firstReject(error);
			reject(error);
		};
		const data = (chunk: Buffer) => {
			size += chunk.length;

			if (size > 4 * 1048576) {
				cancel();
				fail(new Error('drain_body_limit'));

				return;
			}

			chunks.push(chunk);
			firstResolve();
		};

		if (input.h2) {
			const session = connect(input.origin);

			session.on('error', fail);

			const { host, ...headers } = signed.headers;
			const call = session.request({ ':method': 'GET', ':path': signed.url.pathname + signed.url.search, ':authority': host, ...headers });

			let status = 0;

			call.setTimeout(15000, () => call.destroy(new Error('drain_stream_timeout')));

			call.on('response', (h) => {
				status = Number(h[':status']);
			});

			call.on('data', data);
			call.on('error', fail);
			call.on('end', () => resolve({ status, body: Buffer.concat(chunks) }));
			cancel = () => call.close(constants.NGHTTP2_CANCEL);
			close = () => session.destroy();

			probe = async () => {
				try {
					const { host: authority, ...rest } = head.headers;
					const next = session.request({ ':method': 'HEAD', ':path': head.url.pathname + head.url.search, ':authority': authority, ...rest });

					await new Promise<void>((accept, rejectProbe) => {
						next.on('response', (headers) =>
							Number(headers[':status']) === 503 ? accept() : rejectProbe(new Error('drain_h2_new_request_accepted')),
						);

						next.on('error', accept);
						next.setTimeout(1000, () => next.destroy(new Error('drain_h2_probe_timeout')));
						next.end();
					});
				} catch (error) {
					if (
						!(error instanceof Error) ||
						!['ERR_HTTP2_GOAWAY_SESSION', 'ERR_HTTP2_INVALID_SESSION'].includes((error as NodeJS.ErrnoException).code ?? '')
					)
						throw error;
				}
			};

			call.end();
		} else {
			const agent = new Agent({ keepAlive: true, maxSockets: 1 });
			const call = request(signed.url, { method: 'GET', headers: signed.headers, agent, timeout: 15000 }, (response) => {
				response.on('data', data);
				response.on('error', fail);
				response.on('end', () => resolve({ status: response.statusCode ?? 0, body: Buffer.concat(chunks) }));

				cancel = () => {
					response.destroy();
					call.destroy();
					reject(new Error('drain_client_cancelled'));
				};
			});

			call.on('error', fail);
			call.on('timeout', () => call.destroy(new Error('drain_stream_timeout')));

			probe = async () => {
				// Pipeline onto the already admitted connection; no new Agent socket is allowed.
				if (!call.socket || call.socket.destroyed) return;

				call.socket.write(
					`HEAD ${head.url.pathname}${head.url.search} HTTP/1.1\r\n${Object.entries(head.headers)
						.map(([k, v]) => `${k}: ${v}\r\n`)
						.join('')}\r\n`,
				);
			};

			close = () => {
				call.destroy();
				agent.destroy();
			};

			call.end();
		}
	});

	// The operation is intentionally kept in flight while the controller acts.
	void first.catch(() => {});
	void done.catch(() => {});

	return { first, done, probe: () => probe(), cancel: () => cancel(), close: () => close() };
}
