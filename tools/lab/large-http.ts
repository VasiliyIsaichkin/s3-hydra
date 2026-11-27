import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { request, Agent } from 'node:https';

import { signHeaders } from '../../checks/s3s/sigv4';
import { largeBytes } from './large-generator';

type Keys = { access: string; secret: string };

export function largeHttp(ca: Buffer) {
	const agent = new Agent({ keepAlive: true, maxSockets: 2, ca });
	const headers = (method: string, url: URL, keys: Keys, extra: Record<string, string> = {}) => {
		if (!['localhost', '127.0.0.1'].includes(url.hostname) || url.protocol !== 'https:') throw new Error('large_http_scope');
		return signHeaders({ method, url, accessKey: keys.access, secretKey: keys.secret, headers: extra, payloadHash: 'UNSIGNED-PAYLOAD' }).headers;
	};

	return {
		close : () => agent.destroy(),
		part  : async (url: URL, keys: Keys, seed: number, offset: number, length: number): Promise<string> =>
			new Promise((resolve, reject) => {
				const req = request(
					url,
					{ agent, ca, timeout: 90000, method: 'PUT', headers: headers('PUT', url, keys, { 'content-length': String(length) }) },
					(res) => {
						let body = '';

						res.setEncoding('utf8');

						res.on('data', (s) => {
							body += s;

							if (body.length > 65536) req.destroy();
						});

						res.on('end', () =>
							res.statusCode === 200 && typeof res.headers.etag === 'string'
								? resolve(res.headers.etag)
								: reject(new Error(`large_part_status_${res.statusCode ?? 0}`)),
						);

						res.on('error', () => reject(new Error('large_part_response')));
					},
				);

				req.on('timeout', () => req.destroy(new Error('large_part_timeout')));
				req.on('error', () => reject(new Error('large_part_transport')));

				(async () => {
					for (let at = 0; at < length; at += 65536) {
						const chunk = largeBytes(seed, offset + at, Math.min(65536, length - at));

						if (!req.write(chunk)) await once(req, 'drain');
					}

					req.end();
				})().catch(() => req.destroy(new Error('large_generator_write')));
			}),
		get: async (url: URL, keys: Keys, expectedBytes: number, expectedSha: string) =>
			new Promise<{ bytes: number; sha256: string }>((resolve, reject) => {
				const req = request(url, { agent, ca, timeout: 90000, headers: headers('GET', url, keys) }, (res) => {
					if (res.statusCode !== 200) {
						res.resume();
						reject(new Error(`large_get_status_${res.statusCode ?? 0}`));

						return;
					}

					const hash = createHash('sha256');

					let bytes = 0;

					res.on('data', (chunk: Buffer) => {
						bytes += chunk.length;

						if (bytes > expectedBytes) req.destroy();
						else hash.update(chunk);
					});

					res.on('end', () => {
						const sha256 = hash.digest('hex');

						if (bytes !== expectedBytes || sha256 !== expectedSha) reject(new Error('large_full_oracle_mismatch'));
						else resolve({ bytes, sha256 });
					});

					res.on('error', () => reject(new Error('large_get_truncated')));
				});

				req.on('timeout', () => req.destroy(new Error('large_get_timeout')));
				req.on('error', () => reject(new Error('large_get_transport')));
				req.end();
			}),
	};
}
