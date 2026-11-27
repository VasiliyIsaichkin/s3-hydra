import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';

import type { SignedRequest } from '../../checks/s3s/sigv4';

export type ProtocolReply = { status: number; body: Buffer; headers: Record<string, string | string[] | undefined> };

export function protocolTransport(endpoint: URL, ca?: Buffer, timeoutMs = 15000) {
	if (
		!['127.0.0.1', 'localhost'].includes(endpoint.hostname) ||
		!['http:', 'https:'].includes(endpoint.protocol) ||
		(endpoint.protocol === 'https:' && !ca) ||
		endpoint.username ||
		endpoint.password
	)
		throw new Error('local_protocol_scope');

	return (method: string, signed: SignedRequest, body?: Buffer, unknownLength = false, rawTarget?: string): Promise<ProtocolReply> =>
		new Promise((resolve, reject) => {
			if (signed.url.origin !== endpoint.origin && !signed.url.hostname.endsWith('.localhost')) return reject(new Error('local_protocol_origin'));
			if (rawTarget !== undefined && (!rawTarget.startsWith('/') || /[\u0000-\u0020\u007f]/.test(rawTarget)))
				return reject(new Error('local_protocol_target'));

			const headers = {
				...signed.headers,
				...(unknownLength ? { 'transfer-encoding': 'chunked' } : body ? { 'content-length': String(body.length) } : {}),
			};
			const request = (endpoint.protocol === 'https:' ? httpsRequest : httpRequest)(
				{
					hostname : '127.0.0.1',
					port     : endpoint.port,
					method,
					path: rawTarget ?? signed.url.pathname + signed.url.search,
					headers,
					agent: false,
					ca,
					servername : 'localhost',
					timeout    : timeoutMs,
				},
				(response) => {
					const chunks: Buffer[] = [];

					let count = 0;

					response.on('data', (data: Buffer) => {
						count += data.length;

						if (count > 8 * 1024 * 1024) {
							request.destroy();
							reject(new Error('protocol_response_limit'));
						} else chunks.push(data);
					});

					response.on('end', () => resolve({ status: response.statusCode ?? 0, headers: response.headers, body: Buffer.concat(chunks) }));
					response.on('error', () => reject(new Error('protocol_response_failed')));
				},
			);

			request.on('timeout', () => request.destroy(new Error('protocol_timeout')));
			request.on('error', () => reject(new Error('protocol_transport_failed')));
			request.end(body);
		});
}
