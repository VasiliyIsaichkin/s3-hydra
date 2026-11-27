import type { IncomingMessage, ServerResponse } from 'node:http';

/** Controlled HTTP CORS model. It is never evidence of MinIO/provider support. */
export class PolicyFixture {
	private enabled = false;
	private cors = new Map<string, Buffer>();
	configure(enabled: boolean): void {
		this.enabled = enabled;

		if (!enabled) this.cors.clear();
	}
	async handle(incoming: IncomingMessage, response: ServerResponse, afterCommit: () => Promise<void>, loseResponse: boolean): Promise<boolean> {
		const url = new URL(incoming.url ?? '/', 'http://fixture');

		if (!this.enabled || !url.searchParams.has('cors')) return false;

		const bucket = url.pathname.slice(1).replace(/\/$/, '');

		if (bucket.includes('/')) return false;

		if (!bucket) return false;

		let status = 200;
		let bytes: Buffer = Buffer.alloc(0);

		if (incoming.method === 'GET') {
			bytes = this.cors.get(bucket) ?? Buffer.from('<Error><Code>NoSuchCORSConfiguration</Code></Error>');

			if (!this.cors.has(bucket)) status = 404;
		} else if (incoming.method === 'DELETE') this.cors.delete(bucket);
		else if (incoming.method === 'PUT') {
			const chunks: Buffer[] = [];

			let size = 0;

			for await (const part of incoming) {
				const chunk = Buffer.from(part);
				size += chunk.length;

				if (size > 65536) {
					response.writeHead(413).end();

					return true;
				}

				chunks.push(chunk);
			}

			const body = Buffer.concat(chunks);

			if (!body.includes('<CORSConfiguration') || !body.includes('</CORSConfiguration>') || (!this.cors.has(bucket) && this.cors.size >= 16)) {
				response.writeHead(400, { 'content-type': 'application/xml' }).end('<Error><Code>MalformedXML</Code></Error>');

				return true;
			}

			this.cors.set(bucket, body);
		} else return false;

		await afterCommit();

		if (loseResponse) incoming.socket.destroy();
		else response.writeHead(status, { 'content-type': 'application/xml', 'content-length': bytes.length }).end(bytes);

		return true;
	}
}
