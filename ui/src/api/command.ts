import { computed, onScopeDispose, ref, shallowRef, watch } from 'vue';

import { api, asApiError, operationPath, type ApiError } from './client';
import { useFeed } from './feed';
import { refreshAllQueries } from './query';
import { useSession } from './session';
import type { components } from '../../generated/management';

type Mutation = { method: 'POST' | 'PATCH' | 'DELETE'; path: string; body?: unknown; revision?: string };
type Pending = Mutation & { key: string; until: number; siteId: string; generation: number; snapshotCursor: string };
type Result<T> = { data: T; location: string | null; status: number };

export function useCommand() {
	const { state } = useSession();
	const feed = useFeed();
	const busy = ref(false);
	const error = shallowRef<ApiError | null>(null);
	const pending = shallowRef<Pending | null>(null);
	const controller = new AbortController();
	const canRetry = computed(
		() =>
			!!pending.value &&
			state.verified &&
			!busy.value &&
			Date.now() < pending.value.until &&
			feed.connection === 'live' &&
			feed.snapshot?.eventCursor === pending.value.snapshotCursor,
	);

	watch(
		() => state.generation,
		() => {
			pending.value = null;
			error.value = null;
		},
		{ flush: 'sync' },
	);

	onScopeDispose(() => {
		controller.abort();
		pending.value = null;
	});

	async function send<T>(command: Mutation, key: string, remember: Pending | null): Promise<Result<T> | null> {
		busy.value = true;
		error.value = null;
		pending.value = null;

		const generation = state.generation;

		try {
			const result = await api.write<T>(command.method, command.path, command.body, { key, revision: command.revision, signal: controller.signal });

			if (generation !== state.generation || controller.signal.aborted) return null;
			refreshAllQueries();

			return { ...result, location: operationPath(result.location) };
		} catch (failure) {
			if (generation === state.generation && !controller.signal.aborted) {
				error.value = asApiError(failure);

				if (error.value.status === 0 || error.value.status >= 500) pending.value = remember;
			}

			return null;
		} finally {
			busy.value = false;
		}
	}

	function run<T>(command: Mutation, sensitive = false) {
		if (!state.verified || busy.value || pending.value) return Promise.resolve(null);

		const siteId = feed.snapshot?.status.siteId;
		const snapshotCursor = feed.snapshot?.eventCursor;
		const key = crypto.randomUUID();
		const body = sensitive || command.body === undefined ? undefined : (JSON.parse(JSON.stringify(command.body)) as unknown);
		const remember =
			!sensitive && siteId && snapshotCursor
				? { ...command, body, key, siteId, snapshotCursor, generation: state.generation, until: Date.now() + 24 * 60 * 60 * 1_000 }
				: null;

		return send<T>(command, key, remember);
	}

	async function retry<T>() {
		const original = pending.value;

		if (!original || !canRetry.value || Date.now() >= original.until) return null;
		busy.value = true;

		try {
			const status = await api.get<components['schemas']['Status']>('/status', controller.signal);

			if (
				status.siteId !== original.siteId ||
				state.generation !== original.generation ||
				feed.connection !== 'live' ||
				feed.snapshot?.eventCursor !== original.snapshotCursor ||
				Date.now() >= original.until
			)
				return null;
		} catch (failure) {
			error.value = asApiError(failure);

			return null;
		} finally {
			busy.value = false;
		}

		return send<T>(original, original.key, original);
	}

	return {
		busy,
		error,
		pending,
		canRetry,
		run,
		retry,
		discard: () => {
			pending.value = null;
			error.value = null;
		},
	};
}
