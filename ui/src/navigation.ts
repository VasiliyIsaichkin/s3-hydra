import type { Router } from 'vue-router';

export function safeNext(router: Router, path: unknown): string {
	if (typeof path !== 'string' || !path.startsWith('/') || path.startsWith('//') || path.includes('\\')) return '/';

	const match = router.resolve(path);

	return match.matched.length && match.name !== 'login' ? path : '/';
}
