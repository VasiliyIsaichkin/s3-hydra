import type { IncomingMessage } from 'node:http';

export type CreateReceipt = { sequence: number; path: string; uploadId: string; status: number };

/** Test-only receipt oracle. IDs are never supplied to Hydra's resolver. */
export class NativeCreateReceipts {
	private sequence = 0;
	private journaledThrough = 0;
	private entries: CreateReceipt[] = [];
	private saving = Promise.resolve();
	constructor(private persist?: (receipts: readonly CreateReceipt[]) => Promise<void>) {}
	read() {
		return { journaledThrough: this.journaledThrough, entries: this.entries.map((entry) => ({ ...entry })) };
	}
	capture(incoming: IncomingMessage, backend: IncomingMessage): Promise<void> {
		if (incoming.method !== 'POST' || !new URL(incoming.url ?? '/', 'http://fixture').searchParams.has('uploads') || backend.statusCode !== 200)
			return Promise.resolve();

		const chunks: Buffer[] = [];

		let size = 0;

		return new Promise<void>((resolve, reject) => {
			backend.on('data', (chunk: Buffer) => {
				size += chunk.length;

				if (size <= 65536) chunks.push(chunk);
			});

			backend.on('error', () => resolve());

			backend.on('end', () => {
				if (size > 65536) {
					resolve();

					return;
				}

				const raw = Buffer.concat(chunks)
					.toString('utf8')
					.match(/<UploadId>([^<]{1,4096})<\/UploadId>/)?.[1];

				if (!raw) {
					resolve();

					return;
				}

				const uploadId = raw.replace(/&(amp|lt|gt|quot|apos);/g, (_all, name: string) => ({ amp: '&', lt: '<', gt: '>', quot: '"', apos: "'" })[name]!);
				const entry = { sequence: ++this.sequence, path: (incoming.url ?? '/').split('?')[0], uploadId, status: 200 };

				this.entries.push(entry);

				if (this.entries.length > 128) this.entries.shift();

				const snapshot = this.entries.map((value) => ({ ...value }));

				this.saving = this.saving
					.catch(() => undefined)
					.then(async () => {
						await this.persist?.(snapshot);
						this.journaledThrough = entry.sequence;
					});

				this.saving.then(resolve, reject);
			});
		});
	}
}
