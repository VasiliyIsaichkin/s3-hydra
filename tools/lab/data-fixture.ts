import { createHash } from 'node:crypto';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';

import { signHeaders } from '../../checks/s3s/sigv4';
import { secrets } from './fixtures';
import { root, type Manifest } from './model';

const minio = {
	release : 'RELEASE.2025-09-07T16-13-09Z',
	sha256  : '7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f',
	path    : join(root, '.local/bin/minio-RELEASE.2025-09-07T16-13-09Z/minio'),
};

export async function prepareDataFixture() {
	const file = Bun.file(minio.path);

	if (!(await file.exists())) {
		const url = `https://github.com/minio/minio/releases/download/${minio.release}/minio.linux-amd64.${minio.release}`;
		const response = await fetch(url, { signal: AbortSignal.timeout(180000) });

		if (!response.ok) throw new Error('data_fixture_download_unavailable');

		const bytes = new Uint8Array(await response.arrayBuffer());

		if (createHash('sha256').update(bytes).digest('hex') !== minio.sha256) throw new Error('data_fixture_digest_mismatch');
		await mkdir(join(root, '.local/bin', `minio-${minio.release}`), { recursive: true });
		await Bun.write(minio.path, bytes);
	}

	if (
		createHash('sha256')
			.update(new Uint8Array(await Bun.file(minio.path).arrayBuffer()))
			.digest('hex') !== minio.sha256
	)
		throw new Error('data_fixture_digest_mismatch');
}

export async function initializeDataBuckets(manifest: Manifest) {
	const value = await secrets(manifest);

	if (!value.s3Access || !value.s3Secret) throw new Error('fixture_credentials_missing');
	for (const [port, bucket] of [
		[manifest.ports.s3a, 'local-a'],
		[manifest.ports.s3b, 'local-b'],
	] as const) {
		await initializeFixtureBucket(`http://127.0.0.1:${port}/${bucket}`, value.s3Access, value.s3Secret);
	}
}

export async function initializeFixtureBucket(url: string, accessKey: string, secretKey: string) {
	if (new URL(url).hostname !== '127.0.0.1') throw new Error('local_fixture_required');
	// Only owned, idempotent fixture CreateBucket. Product mutations keep one attempt.
	for (let attempt = 0; attempt < 50; attempt++) {
		const signed = signHeaders({ method: 'PUT', url, accessKey, secretKey });
		const result = await fetch(signed.url, {
			method   : 'PUT',
			headers  : signed.headers,
			body     : '',
			signal   : AbortSignal.timeout(5000),
			redirect : 'error',
			proxy    : '',
		});

		await result.arrayBuffer();

		if (result.ok || result.status === 409) return;
		if (result.status !== 503) throw new Error(`fixture_bucket_init_failed:${result.status}`);
		await Bun.sleep(100);
	}

	throw new Error('fixture_bucket_init_timeout:503');
}

if (import.meta.main) {
	await prepareDataFixture();
	console.log(JSON.stringify({ release: minio.release, sha256: minio.sha256, verified: true }));
}
