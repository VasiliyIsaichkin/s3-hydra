import { createRouter, createWebHistory } from 'vue-router';

import { useSession } from './api/session';
import { safeNext } from './navigation';

const recovery = () => import('./views/Recovery.vue');
const access = () => import('./views/Access.vue');

export const router = createRouter({
	history : createWebHistory(),
	routes  : [
		{ path: '/login', name: 'login', component: () => import('./views/Login.vue') },
		{ path: '/', name: 'overview', component: () => import('./views/Dashboard.vue') },
		{ path: '/buckets/:id?', name: 'buckets', component: () => import('./views/Buckets.vue') },
		{ path: '/sources/:id?', name: 'sources', component: () => import('./views/Sources.vue') },
		{ path: '/sites/:id?', name: 'sites', component: () => import('./views/Sites.vue') },
		{ path: '/operations/:id?', name: 'operations', component: () => import('./views/Operations.vue') },
		{ path: '/recovery', name: 'recovery', component: recovery },
		{ path: '/recovery/snapshots/:id', name: 'recovery-snapshot', component: recovery },
		{ path: '/recovery/s3/:id', name: 'recovery-s3', component: recovery },
		{ path: '/recovery/uploads/:id', name: 'recovery-upload', component: recovery },
		{ path: '/access', redirect: '/access/users' },
		{ path: '/access/:section(users|principals|keys|credentials|audit)', component: access, meta: { fullAccess: true } },
		{ path: '/settings', name: 'settings', component: () => import('./views/Settings.vue') },
		{ path: '/:pathMatch(.*)*', redirect: '/' },
	],
	scrollBehavior: (to, from, previous) => previous ?? (to.path !== from.path ? { top: 0 } : undefined),
});

router.beforeEach(async (to) => {
	const auth = useSession();

	if (!auth.state.checked) await auth.verifySession().catch(() => null);
	if (to.name === 'login') return auth.state.verified ? safeNext(router, to.query.next) : true;
	if (!auth.state.session) return { name: 'login', query: { next: to.fullPath } };
	if (to.meta.fullAccess && auth.state.session.user.role !== 'full_access') return { name: 'overview', query: { access: 'restricted' } };
	return true;
});
