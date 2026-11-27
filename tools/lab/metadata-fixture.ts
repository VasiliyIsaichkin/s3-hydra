import { createHash } from 'node:crypto';

const metadataTime = '2026-01-01T00:00:00.000Z';

export function metadataKey(index: number): string {
	if (!Number.isSafeInteger(index) || index < 0 || index >= 30000000) throw new Error('metadata_index');
	return `photo-${index.toString().padStart(8, '0')}`;
}

export function metadataEtag(index: number): string {
	return `"${createHash('md5').update(String(index)).digest('hex')}"`;
}

export type MetadataConfiguration = { bucket: string; count: number };

/** Bounded LIST-only model, off by default. It provides no payload/native compatibility evidence. */
export class MetadataFixture {
	private config?: MetadataConfiguration;
	configure(config: MetadataConfiguration | null): void {
		if (config === null) {
			this.config = undefined;

			return;
		}

		if (!/^[a-z0-9][a-z0-9-]{2,62}$/.test(config.bucket) || !Number.isSafeInteger(config.count) || config.count < 1 || config.count > 30000000)
			throw new Error('metadata_config');

		this.config = { ...config };
	}
	response(method: string | undefined, path: string): string | undefined {
		const config = this.config;
		const url = new URL(path, 'http://metadata-fixture');

		if (!config || method !== 'GET' || url.pathname.replace(/\/$/, '') !== `/${config.bucket}` || url.searchParams.get('list-type') !== '2')
			return undefined;

		const prefix = url.searchParams.get('prefix') ?? '';
		const requested = Number(url.searchParams.get('max-keys') ?? '1000');

		if (!Number.isInteger(requested) || requested < 1 || requested > 1000) throw new Error('metadata_page_size');

		let next = 0;

		const token = url.searchParams.get('continuation-token');

		if (token) {
			const decoded = Buffer.from(token, 'base64url').toString('utf8');
			const match = new RegExp(`^${config.bucket}:([0-9]+)$`).exec(decoded);

			if (!match || Buffer.from(decoded).toString('base64url') !== token) throw new Error('metadata_cursor');
			next = Number(match[1]);

			if (!Number.isSafeInteger(next) || next < 0 || next >= config.count) throw new Error('metadata_cursor');
		}

		const end = prefix === '' || prefix === 'photo-' ? Math.min(config.count, next + requested) : next;
		const entries: string[] = [];

		for (let i = next; i < end; i++)
			entries.push(
				`<Contents><Key>${metadataKey(i)}</Key><LastModified>${metadataTime}</LastModified><ETag>${metadataEtag(i)}</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>`,
			);

		const more = end < config.count && end > next;
		const cursor = more ? `<NextContinuationToken>${Buffer.from(`${config.bucket}:${end}`).toString('base64url')}</NextContinuationToken>` : '';

		return `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>${config.bucket}</Name><KeyCount>${entries.length}</KeyCount><MaxKeys>${requested}</MaxKeys><IsTruncated>${more}</IsTruncated>${entries.join('')}${cursor}</ListBucketResult>`;
	}
}
