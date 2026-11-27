import { computed, ref, shallowRef, watch } from 'vue';
import { useRouter } from 'vue-router';

import { ApiError } from '../api/client';
import { useCommand } from '../api/command';
import { useSession } from '../api/session';
import { acceptedOperationPath } from './recovery-contract';
import type { components } from '../../generated/management';

type Operation = components['schemas']['Operation'];

export function useRecoveryRevision(current: () => string | undefined) {
	const revision = ref<string>();
	const ready = computed(() => Boolean(revision.value && revision.value === current()));
	const review = () => (revision.value = current());

	watch(
		current,
		(next) => {
			if (next && !revision.value) review();
		},
		{ immediate: true },
	);

	return { revision, ready, review };
}

export function useRecoveryAction<T = Operation>(refresh?: () => void, resolved?: (data: T) => void) {
	const { state } = useSession();
	const router = useRouter();
	const command = useCommand();
	const protocolError = shallowRef<ApiError | null>(null);
	const locked = computed(() => command.busy.value || Boolean(command.pending.value));

	watch(command.error, (error) => {
		if (error?.status === 412 || error?.status === 409) refresh?.();
	});

	async function finish(response: Awaited<ReturnType<typeof command.run<T>>>) {
		if (!response) return;
		if (response.status === 200 && resolved) {
			resolved(response.data);

			return;
		}

		const id = (response.data as Operation | null)?.id;
		const route = response.status === 202 && id ? acceptedOperationPath(response.location, id) : null;

		if (route) await router.push(route);
		else protocolError.value = new ApiError(0, 'RecoveryResponseError', 'Не удалось подтвердить адрес операции. Проверьте список операций.');
	}

	function canWrite() {
		return state.verified && state.session?.user.role === 'full_access';
	}

	async function submit(path: string, body: unknown, revision?: string) {
		if (!canWrite() || locked.value) return;
		protocolError.value = null;

		await finish(await command.run<T>({ method: 'POST', path, body, revision }));
	}

	const notice = computed(() => ({
		error     : protocolError.value ?? command.error.value,
		uncertain : Boolean(command.pending.value),
		canRetry  : command.canRetry.value,
		retry     : async () => {
			if (canWrite()) await finish(await command.retry<T>());
		},
		discard: () => {
			command.discard();
			refresh?.();
		},
	}));

	return { pending: command.busy, locked, notice, submit };
}
