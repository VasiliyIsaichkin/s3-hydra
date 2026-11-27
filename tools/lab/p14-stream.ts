import { createHash } from 'node:crypto';

import { PeerClient } from './p11-client';
import { ensure, type Dto, type P14Client, type Session, type SiteIndex } from './p14-client';
import { assertSecretOutputAbsent } from './secret-output';

type Envelope = Dto['EventEnvelope'];
type Frame = { event: Envelope } | { heartbeat: true };

const maxFrameBytes = 1024 * 1024;

export function managementUpstream(headers: Headers) {
	return /^(?:tcp\/)?(127\.0\.0\.1:\d{1,5})$/.exec(headers.get('x-hydra-lab-upstream') ?? '')?.[1] ?? '';
}

function field(lines: string[], name: string) {
	const matching = lines.filter((line) => line.startsWith(name + ':'));

	ensure(matching.length === 1, 'unique_sse_frame_field');

	return matching[0]!.slice(name.length + 1).trimStart();
}

export function parseSseFrame(raw: string): Frame {
	assertSecretOutputAbsent(raw, [...PeerClient.canaries]);

	const lines = raw.split(/\r?\n/).filter(Boolean);

	if (lines.length > 0 && lines.every((line) => line.startsWith(':'))) return { heartbeat: true };

	const eventId = field(lines, 'id'),
		kind = field(lines, 'event');

	let event: Envelope;

	try {
		event = JSON.parse(field(lines, 'data')) as Envelope;
	} catch {
		throw new Error('P14_HTTP:invalid_sse_data');
	}

	ensure(event.eventId === eventId && event.kind === kind && event.schemaVersion === 1 && eventId.length > 8, 'sse_id_kind_schema');
	ensure(['status', 'invalidation', 'progress', 'auth_changed', 'resync_required'].includes(event.kind), 'sse_public_kind');
	ensure(event.data && typeof event.data === 'object', 'typed_sse_data');

	return { event };
}

export class Feed {
	private readonly reader: ReadableStreamDefaultReader<Uint8Array>;
	private readonly decoder = new TextDecoder();
	private pending = '';
	readonly transcript: { kind: string; resourceType?: string; cursorHash?: string }[] = [];
	constructor(
		response: Response,
		private readonly controller: AbortController,
	) {
		ensure(response.status === 200 && /^text\/event-stream\b/.test(response.headers.get('content-type') ?? '') && response.body, 'sse_content_type');
		ensure(response.headers.get('cache-control')?.includes('no-store'), 'sse_no_store');
		this.reader = response.body.getReader();
	}

	async frame(): Promise<Frame | undefined> {
		for (;;) {
			const boundary = /\r?\n\r?\n/.exec(this.pending);

			if (boundary) {
				const raw = this.pending.slice(0, boundary.index);

				this.pending = this.pending.slice(boundary.index + boundary[0].length);

				const frame = parseSseFrame(raw);

				if ('event' in frame)
					this.transcript.push({
						kind         : frame.event.kind,
						resourceType : frame.event.resourceType,
						cursorHash   : createHash('sha256').update(frame.event.eventId).digest('hex'),
					});
				else this.transcript.push({ kind: 'heartbeat' });

				return frame;
			}

			const { value, done } = await this.reader.read();

			if (done) {
				ensure(this.pending.length === 0, 'sse_complete_frame_on_close');

				return undefined;
			}

			this.pending += this.decoder.decode(value, { stream: true });

			ensure(Buffer.byteLength(this.pending, 'utf8') <= maxFrameBytes, 'client_sse_buffer_bound');
		}
	}

	async until(predicate: (event: Envelope) => boolean, forbidden: string[] = []): Promise<Envelope> {
		for (let i = 0; i < 128; i++) {
			const frame = await this.frame();

			ensure(frame, 'sse_closed_before_required_event');

			if ('event' in frame) {
				ensure(!forbidden.includes(frame.event.resourceType), 'sse_privileged_event_received');

				if (predicate(frame.event)) return frame.event;
			}
		}

		throw new Error('P14_HTTP:sse_bounded_event_search');
	}

	async close() {
		this.controller.abort();
		await this.reader.cancel().catch(() => {});
	}
}

export async function stream(client: P14Client, site: SiteIndex, session: Session, cursor?: string, last?: string) {
	const controller = new AbortController();
	const query = cursor === undefined ? '' : '?cursor=' + encodeURIComponent(cursor);
	const response = await client.fetch(site, '/events' + query, {
		session,
		origin  : null,
		headers : last === undefined ? {} : { 'last-event-id': last },
		signal  : AbortSignal.any([controller.signal, AbortSignal.timeout(45000)]),
	});

	try {
		return { feed: new Feed(response, controller), upstream: managementUpstream(response.headers) };
	} catch (error) {
		controller.abort();

		throw error;
	}
}
