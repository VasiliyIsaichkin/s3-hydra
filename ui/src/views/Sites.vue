<script setup lang="ts">
	import { ArrowLeft, Plus } from '@lucide/vue';
	import { computed, ref, watch } from 'vue';
	import { useRoute, useRouter } from 'vue-router';

	import { useCommand } from '../api/command';
	import { usePagination } from '../api/pagination';
	import { useQuery } from '../api/query';
	import { useSession } from '../api/session';
	import CommandNotice from '../components/CommandNotice.vue';
	import Pagination from '../components/Pagination.vue';
	import QueryState from '../components/QueryState.vue';
	import StatusBadge from '../components/StatusBadge.vue';
	import { count, time } from '../presentation';
	import type { components } from '../../generated/management';

	type Schema = components['schemas'];

	const route     = useRoute();
	const router    = useRouter();
	const { state } = useSession();
	const full      = computed(() => state.verified && state.session?.user.role === 'full_access');
	const id        = computed(() => (typeof route.params.id === 'string' ? route.params.id : ''));
	const pager     = usePagination('/sites');
	const list = useQuery<Schema['SitePage']>(
		computed(() => (id.value ? null : pager.path.value)),
		['site'],
	);
	const current = useQuery<Schema['Site']>(
		computed(() => (id.value ? '/sites/' + encodeURIComponent(id.value) : null)),
		['site', 'status'],
	);
	const form     = ref<'create' | 'edit' | 'primary' | null>(null);
	const name     = ref('');
	const reason   = ref('');
	const revision = ref<string>();
	const command  = useCommand();
	const site     = current.data;
	const changed  = computed(() => !!revision.value && !!site.value && revision.value !== site.value.revision);

	function begin(mode: 'create' | 'edit' | 'primary') {
		command.discard();
		form.value     = mode;
		name.value     = mode === 'edit' ? (site.value?.name ?? '') : '';
		reason.value   = '';
		revision.value = site.value?.revision;
	}

	async function submit(retry = false) {
		const change = form.value;

		if (!change) return;

		const path = '/sites' + (change === 'create' ? '' : '/' + id.value) + (change === 'primary' ? '/primary' : '');
		const result = retry
			? await command.retry<Schema['Site']>()
			: await command.run<Schema['Site']>({
					method: change === 'edit' ? 'PATCH' : 'POST',
					path,
					body     : change === 'primary' ? { reason: reason.value } : { name: name.value },
					revision : change === 'create' ? undefined : revision.value,
				});

		if (!result) return;
		form.value = null;

		if (result.location) await router.push(result.location);
		else if (change === 'create' && result.data?.id) await router.push('/sites/' + result.data.id);
	}

	watch([id, () => state.generation], () => {
		form.value = null;

		command.discard();
	});
</script>

<template>
	<section class="page" aria-labelledby="view-title">
		<header class="page-head">
			<div>
				<RouterLink v-if="id" class="crumb" to="/sites"><ArrowLeft :size="15" aria-hidden="true" /> Площадки</RouterLink>
				<h1 id="view-title">{{ id ? (site?.name ?? 'Площадка') : 'Площадки' }}</h1>
				<p v-if="id">
					<code>{{ id }}</code>
				</p>
			</div>
			<button v-if="!id && full" class="button primary" type="button" @click="begin('create')">
				<Plus :size="17" aria-hidden="true" /> Зарегистрировать площадку
			</button>
			<StatusBadge v-if="site" :state="site.mode" />
		</header>
		<section v-if="form && full" class="panel">
			<header class="panel-head">
				<h2>{{ form === 'create' ? 'Новая площадка' : form === 'edit' ? 'Переименование' : 'Назначение primary' }}</h2>
			</header>
			<form class="panel-section" @submit.prevent="submit()">
				<template v-if="form === 'primary'">
					<p>Площадка «{{ site?.name }}» получит приоритет при разрешении конфликтов с политикой primary.</p>
					<label class="field">Причина<textarea v-model="reason" required maxlength="300" data-testid="site-primary-reason"></textarea></label>
				</template>
				<label v-else class="field">Имя<input v-model.trim="name" required maxlength="120" data-testid="site-name" /></label>
				<div v-if="changed" class="state-panel">
					<span>Текущее имя: {{ site?.name }}</span
					><button
						type="button"
						class="button small"
						@click="
							revision = site?.revision;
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
					@retry="submit(true)"
					@reload="current.refresh()"
					@discard="
						current.refresh();
						command.discard();
					"
				/>
				<div class="actions">
					<button type="submit" class="button primary" :disabled="command.busy.value || !!command.pending.value || !full" data-testid="site-submit">
						{{ form === 'primary' ? 'Подтвердить назначение' : 'Сохранить' }}</button
					><button type="button" class="button" @click="form = null">Закрыть</button>
				</div>
			</form>
		</section>
		<section v-if="!id" class="panel">
			<QueryState
				:loading="list.loading.value"
				:error="list.error.value"
				:empty="!list.data.value?.items.length"
				text="Площадки ещё не зарегистрированы."
				@retry="list.error.value?.code === 'PageCursorExpired' ? pager.page(null) : list.refresh()"
			/>
			<div v-if="list.data.value?.items.length" class="scroll-table" role="region" aria-label="Список площадок" tabindex="0">
				<table class="record-table">
					<thead>
						<tr>
							<th scope="col">Площадка</th>
							<th scope="col">Роль</th>
							<th scope="col">Режим</th>
							<th scope="col">Последняя связь</th>
						</tr>
					</thead>
					<tbody>
						<tr v-for="row in list.data.value.items" :key="row.id">
							<td>
								<RouterLink :to="'/sites/' + row.id">{{ row.name }}</RouterLink>
							</td>
							<td>{{ row.primary ? 'Primary' : 'Участник' }}</td>
							<td><StatusBadge :state="row.mode" /></td>
							<td>{{ time(row.lastSeenAt) }}</td>
						</tr>
					</tbody>
				</table>
			</div>
			<Pagination :next="list.data.value?.nextCursor" :started="!!pager.cursor.value" :size="list.data.value?.items.length ?? 0" @page="pager.page" />
		</section>
		<template v-else>
			<QueryState :loading="current.loading.value" :error="current.error.value" :empty="!site" @retry="current.refresh()" />
			<div v-if="site" class="pane-grid">
				<section class="panel">
					<header class="panel-head">
						<h2>Площадка</h2>
						<span v-if="site.primary" class="pill">Primary-площадка</span>
					</header>
					<div class="panel-section">
						<dl class="detail-grid">
							<div>
								<dt>Последняя связь</dt>
								<dd>{{ time(site.lastSeenAt) }}</dd>
							</div>
							<div>
								<dt>Часы</dt>
								<dd>{{ site.clockWarning ? 'Есть расхождение' : 'Нет предупреждений' }}</dd>
							</div>
						</dl>
						<p v-if="site.reason" class="state-panel">{{ site.reason }}</p>
						<div class="actions">
							<RouterLink class="button" :to="{ path: '/recovery', query: { site: id } }">Восстановление</RouterLink>
							<button v-if="full" class="button" type="button" @click="begin('edit')">Переименовать</button>
							<button
								v-if="full && !site.primary && site.mode !== 'registered'"
								class="button primary"
								type="button"
								data-testid="site-primary"
								@click="begin('primary')"
							>
								Назначить primary
							</button>
						</div>
					</div>
				</section>
				<section class="panel">
					<header class="panel-head"><h2>Репликация</h2></header>
					<div v-if="site.replication" class="panel-section">
						<dl class="detail-grid">
							<div>
								<dt>Получено до</dt>
								<dd>{{ count(site.replication.receivedThrough) }}</dd>
							</div>
							<div>
								<dt>Применено до</dt>
								<dd>{{ count(site.replication.appliedThrough) }}</dd>
							</div>
							<div>
								<dt>Подтверждено площадкой</dt>
								<dd>{{ count(site.replication.remoteReceivedThrough) }}</dd>
							</div>
							<div>
								<dt>Применено площадкой</dt>
								<dd>{{ count(site.replication.remoteAppliedThrough) }}</dd>
							</div>
						</dl>
						<p v-if="site.replication.pendingReason" class="muted">{{ site.replication.pendingReason }}</p>
					</div>
					<div v-else class="empty-state">Позиции обмена для этой площадки пока неизвестны.</div>
				</section>
			</div>
		</template>
	</section>
</template>
