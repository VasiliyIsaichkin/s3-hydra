import type { components } from '../../generated/management';

type EventEnvelope = components['schemas']['EventEnvelope'];

const resourceTypes = [
	'status',
	'settings',
	'bucket',
	'source',
	'site',
	'operation',
	'capability',
	'principal',
	'key',
	'credential',
	'user',
	'audit',
	'session',
];
const maxFrame = 65_536;

function record(value: unknown): Record<string, unknown> | null {
	return typeof value === 'object' && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : null;
}

function allowed(value: unknown, ...choices: string[]): boolean {
	return typeof value === 'string' && choices.includes(value);
}

function decimal(value: unknown): boolean {
	return typeof value === 'string' && /^(0|[1-9][0-9]{0,19})$/.test(value) && BigInt(value) <= 18_446_744_073_709_551_615n;
}

function details(raw: Record<string, unknown>, data: Record<string, unknown>): boolean {
	switch (raw.kind) {
		case 'invalidation': {
			const ref = record(data.resource);

			return (
				ref?.resourceType === raw.resourceType &&
				ref?.resourceId === raw.resourceId &&
				allowed(data.reason, 'created', 'updated', 'deleted', 'rights_changed', 'batch') &&
				(data.collectionRevision === undefined || typeof data.collectionRevision === 'string')
			);
		}

		case 'progress': {
			const progress = record(data.progress);

			return (
				raw.resourceType === 'operation' &&
				typeof data.operationId === 'string' &&
				raw.resourceId === data.operationId &&
				typeof data.revision === 'string' &&
				raw.revision === data.revision &&
				allowed(data.state, 'pending', 'running', 'succeeded', 'partial', 'blocked', 'failed') &&
				!!progress &&
				typeof progress.phase === 'string' &&
				typeof progress.cleanupState === 'string' &&
				decimal(progress.completedBytes) &&
				decimal(progress.completedCount) &&
				(progress.totalBytes === undefined || decimal(progress.totalBytes)) &&
				(progress.totalCount === undefined || decimal(progress.totalCount))
			);
		}

		case 'status':
			return (
				raw.resourceType === 'status' &&
				allowed(data.readiness, 'ready', 'degraded', 'blocked') &&
				allowed(data.siteMode, 'connected', 'autonomous', 'manual_rejoin_required') &&
				typeof data.stale === 'boolean' &&
				typeof data.observedAt === 'string' &&
				Number.isFinite(Date.parse(data.observedAt))
			);

		case 'auth_changed':
			return (
				raw.resourceType === 'session' &&
				allowed(data.action, 'reauthenticate', 'refresh_session') &&
				allowed(data.reason, 'session_revoked', 'role_changed', 'password_changed', 'expired')
			);

		case 'resync_required':
			return (
				raw.resourceType === 'status' &&
				data.action === 'fetch_snapshot' &&
				allowed(data.reason, 'expired_cursor', 'epoch_changed', 'authorization_changed', 'slow_consumer', 'gap', 'wrong_site')
			);

		default:
			return false;
	}
}

export class InvalidStream extends Error {
	constructor() {
		super('Несовместимое событие панели');
	}
}

function decodeFrame(id: string, kind: string, lines: string[]): EventEnvelope {
	let raw: Record<string, unknown> | null;

	try {
		raw = record(JSON.parse(lines.join('\n')));
	} catch {
		throw new InvalidStream();
	}

	const data = record(raw?.data);

	if (
		!id ||
		!raw ||
		!data ||
		raw.schemaVersion !== 1 ||
		raw.eventId !== id ||
		raw.kind !== kind ||
		!allowed(raw.resourceType, ...resourceTypes) ||
		(raw.resourceId !== undefined && typeof raw.resourceId !== 'string') ||
		(raw.revision !== undefined && typeof raw.revision !== 'string') ||
		!details(raw, data)
	)
		throw new InvalidStream();

	return raw as EventEnvelope;
}

export async function* parseEventStream(body: ReadableStream<Uint8Array>, onBytes?: () => void): AsyncGenerator<EventEnvelope> {
	const reader = body.getReader();
	const decoder = new TextDecoder('utf-8', { fatal: true });

	let buffered = '';
	let id = '';
	let kind = '';
	let data: string[] = [];
	let frameSize = 0;

	try {
		for (;;) {
			const chunk = await reader.read();

			if (chunk.done) return;
			onBytes?.();

			try {
				buffered += decoder.decode(chunk.value, { stream: true });
			} catch {
				throw new InvalidStream();
			}

			let end = buffered.indexOf('\n');

			while (end >= 0) {
				const line = buffered.slice(0, end).replace(/\r$/, '');
				buffered = buffered.slice(end + 1);
				frameSize += line.length + 1;

				if (frameSize > maxFrame) throw new InvalidStream();
				if (line === '') {
					const event = data.length ? decodeFrame(id, kind, data) : null;
					id = '';
					kind = '';
					data = [];
					frameSize = 0;

					if (event) yield event;
				} else if (!line.startsWith(':')) {
					const separator = line.indexOf(':');
					const field = separator < 0 ? line : line.slice(0, separator);
					const value = separator < 0 ? '' : line.slice(separator + 1).replace(/^ /, '');

					if (field === 'id') {
						if (id || value.includes('\0')) throw new InvalidStream();
						id = value;
					}

					if (field === 'event') {
						if (kind) throw new InvalidStream();
						kind = value;
					}

					if (field === 'data') data.push(value);
				}

				end = buffered.indexOf('\n');
			}

			if (frameSize + buffered.length > maxFrame) throw new InvalidStream();
		}
	} finally {
		await reader.cancel().catch(() => undefined);
		reader.releaseLock();
	}
}

export function retryDelay(attempt: number, retryAfter: string | null, now = Date.now(), random = Math.random()): number {
	const backoff = Math.min(30_000, 500 * 2 ** Math.min(attempt, 6));
	const jittered = Math.round(backoff * (0.5 + random * 0.5));

	if (!retryAfter) return jittered;

	const value = retryAfter.trim();
	const lowerBound = /^\d+$/.test(value) ? Math.min(Number.MAX_SAFE_INTEGER, Number(value) * 1_000) : Date.parse(value) - now;

	return Number.isNaN(lowerBound) ? jittered : Math.max(jittered, lowerBound);
}
