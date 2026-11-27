import { onScopeDispose, ref, shallowRef, watch, type ComputedRef } from 'vue';

import { api, asApiError, type ApiError } from './client';
import { useSession } from './session';

const listeners = new Map<string, Set<() => void>>();
const work: (() => Promise<void>)[] = [];

let active = 0;

function fill() {
	while (active < 4 && work.length) {
		const task = work.shift()!;
		active++;

		void task().finally(() => {
			active--;
			fill();
		});
	}
}

export function refreshTopics(topics: Iterable<string>) {
	const scheduled = new Set<() => void>();

	for (const topic of topics) for (const refresh of listeners.get(topic) ?? []) scheduled.add(refresh);
	for (const refresh of scheduled) refresh();
}

export function refreshAllQueries() {
	refreshTopics(listeners.keys());
}

export function useQuery<T>(path: ComputedRef<string | null> | string, topics: string[]) {
	const data = shallowRef<T | null>(null);
	const error = shallowRef<ApiError | null>(null);
	const loading = ref(false);
	const { state } = useSession();
	const url = () => (typeof path === 'string' ? path : path.value);

	let pending: AbortController | undefined;
	let queued: (() => Promise<void>) | undefined;
	let dirty = false;

	function cancel() {
		pending?.abort();
		pending = undefined;
		dirty = false;

		if (queued) {
			const position = work.indexOf(queued);

			if (position >= 0) work.splice(position, 1);
			queued = undefined;
		}
	}

	function refresh() {
		if (pending) {
			if (!queued) dirty = true;
			return;
		}

		const current = url();
		loading.value = !!current && !!state.session;
		error.value = null;

		if (!current || !state.session) return;

		const generation = state.generation;
		const controller = new AbortController();
		pending = controller;

		queued = async () => {
			queued = undefined;

			try {
				const next = await api.get<T>(current, controller.signal);

				if (!controller.signal.aborted && generation === state.generation && current === url()) data.value = next;
			} catch (failure) {
				if (!controller.signal.aborted && generation === state.generation) error.value = asApiError(failure);
			} finally {
				if (pending === controller) {
					pending = undefined;

					if (dirty) {
						dirty = false;

						refresh();
					} else loading.value = false;
				}
			}
		};

		work.push(queued);
		fill();
	}

	for (const topic of new Set(topics)) {
		if (!listeners.has(topic)) listeners.set(topic, new Set());
		listeners.get(topic)!.add(refresh);
	}

	watch(
		[url, () => state.generation],
		() => {
			cancel();
			data.value = null;

			refresh();
		},
		{ immediate: true, flush: 'sync' },
	);

	onScopeDispose(() => {
		cancel();

		for (const topic of topics) {
			const subscribers = listeners.get(topic);

			subscribers?.delete(refresh);

			if (subscribers?.size === 0) listeners.delete(topic);
		}
	});

	return { data, error, loading, refresh };
}
