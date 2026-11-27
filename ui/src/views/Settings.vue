<script setup lang="ts">
	import { computed, ref, watch } from 'vue';
	import { useRoute } from 'vue-router';

	import { useCommand } from '../api/command';
	import { useQuery } from '../api/query';
	import { useSession } from '../api/session';
	import CommandNotice from '../components/CommandNotice.vue';
	import QueryState from '../components/QueryState.vue';
	import { label } from '../presentation';
	import type { components } from '../../generated/management';

	type Schema = components['schemas'];

	const route        = useRoute();
	const auth         = useSession();
	const full         = computed(() => auth.state.verified && auth.state.session?.user.role === 'full_access');
	const passwordView = computed(() => route.query.tab === 'password' && full.value);
	const current      = useQuery<Schema['Settings']>('/settings', ['settings']);
	const command      = useCommand();
	const mode         = ref<Schema['ClientAuthMode']>('own_only');
	const revision     = ref<string>();
	const editing      = ref(false);
	const message      = ref('');
	const before       = ref('');
	const after        = ref('');
	const definitions: Record<Schema['ClientAuthMode'], string> = {
		own_only      : 'Приложения используют ключи, выданные в s3-hydra.',
		provider_only : 'Приложения используют ключи настроенных провайдерских профилей с клиентскими правами.',
		both          : 'Разрешены собственные ключи и ключи настроенных клиентских профилей провайдеров.',
	};

	function begin() {
		const value = current.data.value;

		if (!value) return;
		mode.value     = value.clientAuthMode;
		revision.value = value.revision;
		message.value  = '';
		editing.value  = true;

		command.discard();
	}

	async function save(retry = false) {
		const result = retry
			? await command.retry<Schema['Settings']>()
			: await command.run<Schema['Settings']>({
					method   : 'PATCH',
					path     : '/settings',
					revision : revision.value,
					body     : { clientAuthMode: mode.value },
				});

		if (result) {
			editing.value = false;
			message.value = 'Режим доступа сохранён.';
		}
	}

	async function password() {
		const user = auth.state.session?.user;

		if (!user) return;
		try {
			const result = await command.run(
				{ method: 'POST', path: '/auth/password', revision: user.revision, body: { oldPassword: before.value, newPassword: after.value } },
				true,
			);

			if (result) auth.clearSession();
		} finally {
			before.value = '';
			after.value  = '';
		}
	}

	watch([full, passwordView], () => {
		before.value = '';
		after.value  = '';
	});

	watch(
		() => auth.state.generation,
		() => {
			editing.value = false;

			command.discard();
		},
	);
</script>

<template>
	<section class="page" aria-labelledby="view-title">
		<header class="page-head">
			<div>
				<h1 id="view-title">{{ passwordView ? 'Смена пароля' : 'Настройки' }}</h1>
			</div>
		</header>
		<section v-if="passwordView" class="panel">
			<form class="field-grid" @submit.prevent="password">
				<label class="field">Текущий пароль<input v-model="before" type="password" autocomplete="current-password" required /></label>
				<label class="field">Новый пароль<input v-model="after" type="password" autocomplete="new-password" minlength="12" required /></label>
				<CommandNotice :error="command.error.value" @reload="auth.verifySession()" />
				<div class="actions">
					<button type="submit" class="button primary" :disabled="command.busy.value">Изменить пароль</button
					><RouterLink class="button" to="/settings">Отмена</RouterLink>
				</div>
			</form>
		</section>
		<section v-else class="panel">
			<header class="panel-head">
				<div>
					<h2>Клиентский доступ к S3</h2>
					<p>Как приложения аутентифицируются в s3-hydra.</p>
				</div>
				<button v-if="full && !editing && current.data.value" type="button" class="button" data-testid="settings-edit" @click="begin">Изменить</button>
			</header>
			<QueryState :loading="current.loading.value" :error="current.error.value" :empty="!current.data.value" @retry="current.refresh()" />
			<div v-if="current.data.value && !editing" class="panel-section">
				<strong data-testid="settings-mode">{{ label(current.data.value.clientAuthMode) }}</strong>
				<p class="muted">{{ definitions[current.data.value.clientAuthMode] }}</p>
				<p v-if="message" role="status">{{ message }}</p>
			</div>
			<form v-if="editing && full" class="panel-section" @submit.prevent="save()">
				<label class="field"
					>Режим доступа<select v-model="mode" data-testid="settings-auth-mode">
						<option v-for="(_, value) in definitions" :key="value" :value="value">{{ label(value) }}</option>
					</select></label
				>
				<p class="muted">{{ definitions[mode] }} Изменение влияет на новые запросы приложений.</p>
				<div v-if="current.data.value && revision !== current.data.value.revision" class="state-panel">
					<span>Текущий режим: {{ label(current.data.value.clientAuthMode) }}</span
					><button
						type="button"
						class="button"
						@click="
							revision = current.data.value?.revision;
							command.discard();
						"
					>
						Использовать текущую ревизию
					</button>
				</div>
				<CommandNotice
					:error="command.error.value"
					:can-retry="command.canRetry.value"
					:pending="!!command.pending.value"
					@reload="current.refresh()"
					@retry="save(true)"
					@discard="
						command.discard();
						current.refresh();
					"
				/>
				<div class="actions">
					<button class="button primary" type="submit" :disabled="command.busy.value || !!command.pending.value" data-testid="settings-save">
						Сохранить режим</button
					><button class="button" type="button" @click="editing = false">Закрыть</button>
				</div>
			</form>
		</section>
	</section>
</template>
