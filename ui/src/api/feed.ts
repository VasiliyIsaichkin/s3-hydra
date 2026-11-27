import { shallowReactive } from 'vue';

import { api, apiPath, asApiError, responseError } from './client';
import { refreshAllQueries, refreshTopics } from './query';
import { useSession } from './session';
import { InvalidStream, parseEventStream, retryDelay } from './sse';
import type { components } from '../../generated/management';

type Snapshot = components['schemas']['Snapshot'];
type Connection = 'idle' | 'syncing' | 'live' | 'reconnecting';

const state = shallowReactive({
	connection : 'idle' as Connection,
	snapshot   : null as Snapshot | null,
	retryAt    : null as number | null,
});
const privateTopics = new Set(['user', 'principal', 'key', 'credential', 'audit']);

function waitFor(delay: number, signal: AbortSignal): Promise<void> {
	return new Promise((resolve) => {
		if (signal.aborted) return resolve();

		const finish = () => {
			clearTimeout(timer);
			signal.removeEventListener('abort', finish);
			resolve();
		};
		const timer = setTimeout(finish, Math.min(delay, 2_147_483_647));

		signal.addEventListener('abort', finish, { once: true });
	});
}

async function until(when: number, signal: AbortSignal) {
	while (!signal.aborted && when > Date.now()) await waitFor(when - Date.now(), signal);
}

export function openUiFeed(signal: AbortSignal) {
	const auth = useSession();
	state.connection = 'syncing';
	state.snapshot = null;
	state.retryAt = null;

	const topics = new Map<string, string>();

	let pending: ReturnType<typeof setTimeout> | undefined;

	async function sync() {
		let cursor: string | null = null;
		let attempt = 0;
		let initial = true;
		let recovering = false;

		try {
			while (!signal.aborted && auth.state.session) {
				const transfer = new AbortController();
				const readSignal = AbortSignal.any([signal, transfer.signal]);

				let watchdog: ReturnType<typeof setTimeout> | undefined;

				const activity = () => {
					clearTimeout(watchdog);
					watchdog = setTimeout(() => transfer.abort(), 90_000);
				};

				let retryAfter: string | null = null;

				try {
					activity();

					if ((recovering || !auth.state.verified) && !(await auth.verifySession(readSignal))) return;
					if (!cursor) {
						state.connection = 'syncing';

						const snapshot: Snapshot = await api.get<Snapshot>('/snapshot', readSignal);

						if (signal.aborted) return;
						if (!snapshot.eventCursor || !snapshot.status?.siteId) throw new InvalidStream();
						state.snapshot = snapshot;
						cursor = snapshot.eventCursor;
						initial = true;

						refreshAllQueries();
					}

					const response: Response = await fetch(apiPath(initial ? '/events?cursor=' + encodeURIComponent(cursor) : '/events'), {
						credentials : 'same-origin',
						cache       : 'no-store',
						redirect    : 'error',
						signal      : readSignal,
						headers     : initial ? { Accept: 'text/event-stream' } : { Accept: 'text/event-stream', 'Last-Event-ID': cursor },
					});

					if (!response.ok) throw await responseError(response, '/events');
					if (!response.body || !response.headers.get('Content-Type')?.startsWith('text/event-stream')) throw new InvalidStream();
					// A frame may advance the cursor before its REST read finishes.
					if (!initial && recovering) refreshAllQueries();
					initial = false;
					state.connection = 'live';

					for await (const event of parseEventStream(response.body, () => {
						activity();
						attempt = 0;
					})) {
						if (signal.aborted) return;
						if (event.kind === 'auth_changed') {
							auth.suspendSession();
							cursor = null;
							break;
						}

						if (event.kind === 'resync_required') {
							cursor = null;
							break;
						}

						if (auth.state.session?.user.role === 'read_only' && privateTopics.has(event.resourceType)) throw new InvalidStream();
						topics.set(event.resourceType + ':' + ('resourceId' in event ? (event.resourceId ?? '') : ''), event.resourceType);

						if (topics.size > 128) {
							cursor = null;
							break;
						}

						cursor = event.eventId;

						pending ??= setTimeout(() => {
							refreshTopics(new Set(topics.values()));
							topics.clear();
							pending = undefined;
						}, 250);
					}
				} catch (error) {
					const failure = asApiError(error);
					retryAfter = failure.retryAfter;

					if (error instanceof InvalidStream || failure.status === 400) cursor = null;
				} finally {
					clearTimeout(watchdog);
					transfer.abort();
				}

				if (signal.aborted || !auth.state.session) return;
				clearTimeout(pending);
				pending = undefined;

				topics.clear();
				auth.suspendSession();
				recovering = true;
				state.connection = cursor ? 'reconnecting' : 'syncing';

				const deadline = Date.now() + retryDelay(attempt++, retryAfter);
				state.retryAt = deadline;

				await until(deadline, signal);

				if (signal.aborted) return;
				state.retryAt = null;
			}
		} finally {
			clearTimeout(pending);
		}
	}

	void sync();
}

export function stopUiFeed() {
	state.connection = 'idle';
	state.snapshot = null;
	state.retryAt = null;
}

export function useFeed() {
	return state;
}
