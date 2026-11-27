<script setup lang="ts">
	import { KeyRound, Link2, LockKeyhole } from '@lucide/vue';
	import { onScopeDispose, ref } from 'vue';
	import { useRoute, useRouter } from 'vue-router';

	import { asApiError, type ApiError } from '../api/client';
	import { useSession } from '../api/session';
	import { retryDelay } from '../api/sse';
	import { safeNext } from '../navigation';

	const route      = useRoute();
	const router     = useRouter();
	const auth       = useSession();
	const login      = ref('');
	const password   = ref('');
	const busy       = ref(false);
	const limited    = ref(false);
	const error      = ref<ApiError | null>(null);
	const controller = new AbortController();

	let retryTimer: ReturnType<typeof setTimeout> | undefined;

	async function submit() {
		if (busy.value || limited.value) return;
		busy.value  = true;
		error.value = null;

		try {
			await auth.login(login.value, password.value, controller.signal);

			if (!controller.signal.aborted) await router.replace(safeNext(router, route.query.next));
		} catch (failure) {
			error.value = asApiError(failure);

			if (error.value.status === 429 || (error.value.status === 503 && error.value.retryAfter)) {
				limited.value = true;

				retryTimer = setTimeout(
					() => {
						limited.value = false;
					},
					Math.min(2_147_483_647, retryDelay(0, error.value.retryAfter)),
				);
			}
		} finally {
			password.value = '';
			busy.value     = false;
		}
	}

	onScopeDispose(() => {
		controller.abort();
		clearTimeout(retryTimer);
		password.value = '';
	});
</script>

<template>
	<section class="login-panel" aria-labelledby="login-title">
		<div class="login-heading">
			<span class="login-mark"><LockKeyhole :size="24" :stroke-width="1.6" aria-hidden="true" /></span>
			<h1 id="login-title">Вход в панель</h1>
			<p>Используйте локальную учётную запись s3-hydra.</p>
		</div>
		<form class="login-form" @submit.prevent="submit">
			<label class="field" for="login-name"
				>Логин<input
					id="login-name"
					v-model="login"
					name="username"
					type="text"
					autocomplete="username"
					required
					spellcheck="false"
					autocapitalize="none"
			/></label>
			<label class="field" for="login-password"
				>Пароль<input id="login-password" v-model="password" name="password" type="password" autocomplete="current-password" required
			/></label>
			<div v-if="error" class="form-error" role="alert">{{ error.message }}</div>
			<button class="button primary login-button" type="submit" :disabled="busy || limited">
				<KeyRound :size="17" aria-hidden="true" />{{ busy ? 'Проверка…' : limited ? 'Повтор временно ограничен' : 'Войти' }}
			</button>
		</form>
		<div class="login-foot"><Link2 :size="15" aria-hidden="true" /><span>Сеанс действует на этой площадке.</span></div>
	</section>
</template>
