import { computed } from 'vue';
import { useRoute, useRouter } from 'vue-router';

export function usePagination(base: string, pageSize = 30) {
	const route = useRoute();
	const router = useRouter();
	const cursor = computed(() => (typeof route.query.page === 'string' ? route.query.page : null));
	const path = computed(() => `${base}?pageSize=${pageSize}${cursor.value ? '&cursor=' + encodeURIComponent(cursor.value) : ''}`);

	function page(next: string | null) {
		void router.push({ path: route.path, query: { ...route.query, page: next ?? undefined } });
	}

	return { cursor, path, page };
}
