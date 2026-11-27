import { signHeaders } from '../../checks/s3s/sigv4';
import { secrets } from './fixtures';
import { PeerClient } from './p11-client';

/** Independent access only to this run's owned MinIO fixtures. */
export async function rawObject(client: PeerClient, source: 0 | 1, key: string, method = 'GET', body?: string) {
	const fixture = client.m.sources[source],
		values = await secrets(client.m);

	PeerClient.remember({ accessKeyId: values.s3Access, secretAccessKey: values.s3Secret });

	const url = new URL('/' + fixture.bucket + '/' + key.split('/').map(encodeURIComponent).join('/'), fixture.origin);
	const signed = signHeaders({ url, method, accessKey: values.s3Access!, secretKey: values.s3Secret!, body });

	return fetch(signed.url, { method, headers: signed.headers, body, tls: { ca: client.ca }, signal: AbortSignal.timeout(10000) });
}
