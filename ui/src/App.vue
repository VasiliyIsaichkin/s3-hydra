<script setup lang="ts">
	import {
		Activity,
		Archive,
		Cable,
		ChevronDown,
		CircleAlert,
		Clock3,
		Database,
		Gauge,
		KeyRound,
		LifeBuoy,
		LogOut,
		Menu,
		Moon,
		Network,
		Settings,
		Sun,
	} from '@lucide/vue';
	import { darkTheme, NConfigProvider, ruRU, dateRuRU, type GlobalThemeOverrides } from 'naive-ui';
	import { computed, onMounted, onScopeDispose, ref, watch } from 'vue';
	import { useRoute, useRouter } from 'vue-router';

	import { asApiError } from './api/client';
	import { openUiFeed, stopUiFeed, useFeed } from './api/feed';
	import { useSession } from './api/session';
	import { time } from './presentation';

	const route      = useRoute();
	const router     = useRouter();
	const auth       = useSession();
	const feed       = useFeed();
	const theme      = ref<'dark' | 'light'>(document.documentElement.dataset.mode === 'light' ? 'light' : 'dark');
	const menu       = ref(false);
	const loggingOut = ref(false);
	const error      = ref('');
	const nav = [
		{ title: 'Обзор', path: '/', icon: Gauge },
		{ title: 'Бакеты', path: '/buckets', icon: Archive },
		{ title: 'Источники', path: '/sources', icon: Cable },
		{ title: 'Площадки', path: '/sites', icon: Network },
		{ title: 'Операции', path: '/operations', icon: Activity },
		{ title: 'Восстановление', path: '/recovery', icon: LifeBuoy },
		{ title: 'Доступ', path: '/access/users', match: '/access', icon: KeyRound, full: true },
		{ title: 'Настройки', path: '/settings', icon: Settings },
	];
	const full      = computed(() => auth.state.session?.user.role === 'full_access' && auth.state.verified);
	const ownSite   = computed(() => feed.snapshot?.status.siteId);
	const siteLabel = computed(() => feed.snapshot?.sites.items.find((site) => site.id === ownSite.value)?.name ?? ownSite.value ?? 'Площадка');
	const streamLabel = computed(
		() => ({ idle: 'Подключение', syncing: 'Обновляем снимок', live: 'События подключены', reconnecting: 'Переподключение' })[feed.connection],
	);
	const themeOverrides: GlobalThemeOverrides = {
		common: {
			fontFamily          : 'var(--font-body)',
			primaryColor        : 'var(--accent)',
			primaryColorHover   : 'var(--accent-hover)',
			primaryColorPressed : 'var(--accent)',
			borderRadius        : '6px',
			textColor2          : 'var(--text)',
			bodyColor           : 'var(--canvas)',
		},
	};

	let feedController: AbortController | undefined;

	function themeChange() {
		theme.value                           = theme.value === 'dark' ? 'light' : 'dark';
		document.documentElement.dataset.mode = theme.value;

		try {
			localStorage.setItem('hydra.theme', theme.value);
		} catch {
			/* preference stays active for this tab */
		}
	}

	function resume() {
		feedController?.abort();

		if (!auth.state.session) {
			stopUiFeed();

			return;
		}

		feedController = new AbortController();

		openUiFeed(feedController.signal);
	}

	async function logout() {
		loggingOut.value = true;
		error.value      = '';

		try {
			await auth.logout();
		} catch (failure) {
			error.value = asApiError(failure).message;
		} finally {
			loggingOut.value = false;
		}
	}

	function leavePage() {
		auth.suspendSession();
		feedController?.abort();
	}

	function restored(event: PageTransitionEvent) {
		if (event.persisted) void auth.verifySession().then(resume).catch(resume);
	}

	watch(
		() => auth.state.generation,
		() => {
			resume();

			if (!auth.state.session && route.name !== 'login') void router.replace({ name: 'login', query: { next: route.fullPath } });
			else if (route.meta.fullAccess && auth.state.session?.user.role !== 'full_access')
				void router.replace({ name: 'overview', query: { access: 'restricted' } });
		},
	);

	watch(
		() => route.path,
		() => {
			menu.value  = false;
			error.value = '';
		},
	);

	onMounted(() => {
		window.addEventListener('pagehide', leavePage);
		window.addEventListener('pageshow', restored);
	});

	onScopeDispose(() => {
		feedController?.abort();
		window.removeEventListener('pagehide', leavePage);
		window.removeEventListener('pageshow', restored);
	});
</script>

<template>
	<NConfigProvider :theme="theme === 'dark' ? darkTheme : null" :theme-overrides="themeOverrides" :locale="ruRU" :date-locale="dateRuRU">
		<a v-if="route.name !== 'login'" class="skip-link" href="#main-content">К основному содержимому</a>
		<header class="app-top">
			<div class="app-top-inner">
				<RouterLink class="brand" to="/" aria-label="s3-hydra, обзор">
					<span class="brand-mark"><Database :size="20" :stroke-width="1.7" aria-hidden="true" /></span>
					<span>s3-hydra</span>
				</RouterLink>
				<div v-if="auth.state.session && route.name !== 'login'" class="top-context">
					<RouterLink v-if="ownSite" :to="'/sites/' + ownSite" class="site-context" :title="siteLabel"
						><Network :size="16" aria-hidden="true" /><span>{{ siteLabel }}</span></RouterLink
					>
					<span
						class="connection"
						:data-live="feed.connection === 'live'"
						data-testid="stream-state"
						role="status"
						:title="feed.retryAt ? 'Следующая попытка ' + time(feed.retryAt) : 'Состояние канала событий'"
					>
						<Activity v-if="feed.connection === 'live'" :size="15" aria-hidden="true" />
						<Clock3 v-else :size="15" aria-hidden="true" />
						<span>{{ streamLabel }}</span>
					</span>
				</div>
				<div class="top-actions">
					<button
						class="icon-button"
						type="button"
						data-testid="theme-toggle"
						:aria-label="theme === 'dark' ? 'Включить светлую тему' : 'Включить тёмную тему'"
						@click="themeChange"
					>
						<Sun v-if="theme === 'dark'" :size="19" aria-hidden="true" /><Moon v-else :size="19" aria-hidden="true" />
					</button>
					<details v-if="auth.state.session && route.name !== 'login'" class="account">
						<summary :aria-label="'Учётная запись ' + auth.state.session.user.displayName">
							<span class="avatar" aria-hidden="true">{{ auth.state.session.user.displayName.slice(0, 1).toLocaleUpperCase('ru-RU') }}</span
							><span class="account-name">{{ auth.state.session.user.displayName }}</span
							><ChevronDown :size="14" aria-hidden="true" />
						</summary>
						<div class="account-panel">
							<strong>{{ auth.state.session.user.displayName }}</strong>
							<span class="muted">{{ auth.state.session.user.role === 'full_access' ? 'Полный доступ' : 'Только чтение' }}</span>
							<RouterLink v-if="full" to="/settings?tab=password">Сменить пароль</RouterLink>
							<button type="button" class="button" data-testid="logout" :disabled="loggingOut" @click="logout">
								<LogOut :size="16" aria-hidden="true" /> Выйти
							</button>
							<p v-if="error" class="error-text" role="alert">{{ error }}</p>
						</div>
					</details>
					<button
						v-if="auth.state.session && route.name !== 'login'"
						class="icon-button nav-toggle"
						type="button"
						aria-label="Меню"
						:aria-expanded="menu"
						aria-controls="navigation"
						@click="menu = !menu"
					>
						<Menu :size="20" aria-hidden="true" />
					</button>
				</div>
			</div>
		</header>
		<main v-if="route.name === 'login'" class="login-main" id="main-content"><RouterView /></main>
		<div v-else-if="auth.state.session" class="app-frame">
			<aside id="navigation" class="sidebar" :data-open="menu" @keydown.esc="menu = false">
				<nav aria-label="Основная навигация">
					<RouterLink
						v-for="item in nav.filter((entry) => !entry.full || full)"
						:key="item.path"
						:to="item.path"
						:class="{ selected: item.path === '/' ? route.path === '/' : route.path.startsWith(item.match ?? item.path) }"
					>
						<component :is="item.icon" :size="18" :stroke-width="1.75" aria-hidden="true" /><span>{{ item.title }}</span>
					</RouterLink>
				</nav>
				<div class="sidebar-foot">
					<span class="mono">s3-hydra</span><span>{{ auth.state.session.user.role === 'read_only' ? 'Только чтение' : 'Управление' }}</span>
				</div>
			</aside>
			<main id="main-content" class="workspace" tabindex="-1">
				<div v-if="route.query.access === 'restricted'" class="inline-notice" role="status">
					<CircleAlert :size="17" aria-hidden="true" /> Раздел требует полного доступа.
				</div>
				<div v-if="route.meta.fullAccess && auth.state.session.user.role !== 'full_access'" class="empty-state" role="status">
					Проверяем доступ к этому разделу.
				</div>
				<RouterView v-else />
			</main>
		</div>
	</NConfigProvider>
</template>
