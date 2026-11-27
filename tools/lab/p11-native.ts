import { createHash } from 'node:crypto';

import { signHeaders } from '../../checks/s3s/sigv4';
import { secrets } from './fixtures';
import { PeerClient } from './p11-client';

/** Only the two endpoints and private credentials of this owned fixture. */
export async function peerNative(c: PeerClient, index: number, bucket: string, key: string, method = 'GET', body?: string, query = '') {
	if (![0, 1].includes(index)) throw new Error('peer_native_fixture_index');

	const s = await secrets(c.m);

	if (!s.s3Access || !s.s3Secret) throw new Error('minio_required');
	PeerClient.remember({ accessKeyId: s.s3Access, secretAccessKey: s.s3Secret });

	const url = new URL(`/${bucket}${key ? '/' + key.split('/').map(encodeURIComponent).join('/') : ''}${query}`, c.m.sources[index].origin);
	const headers: Record<string, string> = {};

	if (query === '?versioning' && body) headers['content-md5'] = createHash('md5').update(body).digest('base64');

	const signed = signHeaders({ method, url, accessKey: s.s3Access, secretKey: s.s3Secret, body, headers });

	return fetch(signed.url, { method, body, headers: signed.headers, tls: { ca: c.ca }, signal: AbortSignal.timeout(20000) });
}
