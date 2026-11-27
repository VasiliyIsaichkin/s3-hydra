import { computed, ref } from 'vue';

import { useQuery } from '../api/query';
import { useSession } from '../api/session';
import { pagePath } from './access-model';

export function useAccessPage<T extends { nextCursor: string | null }>(kind: string, topic: string) {
	const { state } = useSession();
	const cursors = ref<(string | null)[]>([null]);
	const path = computed(() => (state.verified && state.session?.user.role === 'full_access' ? pagePath(kind, cursors.value.at(-1) ?? null) : null));
	const query = useQuery<T>(path, [topic]);
	const pageNumber = computed(() => cursors.value.length);

	function next() {
		const cursor = query.data.value?.nextCursor;

		if (cursor && !query.loading.value && !query.error.value) cursors.value.push(cursor);
	}

	function previous() {
		if (cursors.value.length > 1) cursors.value.pop();
	}

	function first() {
		if (cursors.value.length > 1) cursors.value = [null];
		else query.refresh();
	}

	return { ...query, pageNumber, next, previous, first };
}
