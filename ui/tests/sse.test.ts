import { describe, expect, test } from 'bun:test';

import { parseEventStream, retryDelay } from '../src/api/sse';

const eventId = 'opaque.1';
const event = {
	eventId,
	schemaVersion : 1,
	kind          : 'invalidation',
	resourceType  : 'source',
	data          : { reason: 'updated', resource: { resourceType: 'source' } },
} as const;

function stream(...chunks: Uint8Array[]): ReadableStream<Uint8Array> {
	return new ReadableStream({
		start(controller) {
			for (const chunk of chunks) controller.enqueue(chunk);
			controller.close();
		},
	});
}

async function read(body: ReadableStream<Uint8Array>) {
	const events = [];

	for await (const value of parseEventStream(body)) events.push(value);
	return events;
}

describe('P15 / SSE', () => {
	const bytes = new TextEncoder();
	const frame = `id: ${eventId}\r\nevent: invalidation\r\ndata: ${JSON.stringify(event)}\r\n\r\n`;

	test('decodes split CRLF and UTF-8 and skips heartbeat comments', async () => {
		const raw = bytes.encode(`: heartbeat\r\n\r\n${frame}`);
		const chunks = Array.from(raw, (byte) => Uint8Array.of(byte));

		expect(await read(stream(...chunks))).toEqual([event]);
	});

	test('does not acknowledge an incomplete frame or a changed identity', async () => {
		expect(await read(stream(bytes.encode(frame.slice(0, -4))))).toEqual([]);
		await expect(read(stream(bytes.encode(frame.replace('opaque.1', 'opaque.2'))))).rejects.toThrow();
	});

	test('rejects oversized and incompatible frames', async () => {
		await expect(read(stream(bytes.encode(`data: ${'x'.repeat(65_537)}`)))).rejects.toThrow();
		await expect(read(stream(bytes.encode(frame.replace('"schemaVersion":1', '"schemaVersion":2'))))).rejects.toThrow();
	});

	test('honors both Retry-After forms across backoff and jitter', () => {
		expect(retryDelay(10, '61', 0, 0)).toBe(61_000);
		expect(retryDelay(0, 'Thu, 01 Jan 1970 00:00:10 GMT', 1_000, 0)).toBe(9_000);
		expect(retryDelay(1, 'invalid', 0, 0)).toBe(500);
	});
});
