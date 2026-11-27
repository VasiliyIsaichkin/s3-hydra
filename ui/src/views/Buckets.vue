<script setup lang="ts">
	import { ArrowLeft, Plus } from '@lucide/vue';
	import { computed, reactive, ref, watch } from 'vue';
	import { useRoute, useRouter } from 'vue-router';

	import { useCommand } from '../api/command';
	import { usePagination } from '../api/pagination';
	import { useQuery } from '../api/query';
	import { useSession } from '../api/session';
	import CommandNotice from '../components/CommandNotice.vue';
	import Pagination from '../components/Pagination.vue';
	import QueryState from '../components/QueryState.vue';
	import StatusBadge from '../components/StatusBadge.vue';
	import BucketBindings from './bucket-bindings.vue';
	import BucketPolicy from './bucket-policy.vue';
	import type { components } from '../../generated/management';

	type Schema = components['schemas'];

	const route     = useRoute();
	const router    = useRouter();
	const { state } = useSession();
	const full      = computed(() => state.verified && state.session?.user.role === 'full_access');
	const id        = computed(() => (typeof route.params.id === 'string' ? route.params.id : ''));
	const pager     = usePagination('/buckets');
	const list = useQuery<Schema['BucketPage']>(
		computed(() => (id.value ? null : pager.path.value)),
		['bucket', 'source', 'operation', 'capability'],
	);
	const current = useQuery<Schema['Bucket']>(
		computed(() => (id.value ? '/buckets/' + encodeURIComponent(id.value) : null)),
		['bucket', 'source', 'operation', 'capability'],
	);
	const form     = ref<'create' | 'edit' | 'delete' | null>(null);
	const draft    = reactive({ name: '', displayName: '', conflictMode: 'primary_site' as Schema['ConflictMode'] });
	const revision = ref<string>();
	const command  = useCommand();
	const bucket   = current.data;
	const tab      = computed(() => (route.query.tab === 'policy' ? 'policy' : 'bindings'));

	function begin(mode: 'create' | 'edit' | 'delete') {
		Object.assign(draft, { name: '', displayName: mode === 'edit' ? (bucket.value?.displayName ?? '') : '', conflictMode: 'primary_site' });
		revision.value = mode === 'create' ? undefined : bucket.value?.revision;
		form.value     = mode;

		command.discard();
	}

	async function apply(retry = false) {
		const mode = form.value;

		if (!mode) return;

		const body =
			mode === 'create'
				? {
						name        : draft.name,
						displayName : draft.displayName,
						policy      : { conflictMode: draft.conflictMode },
					}
				: mode === 'edit'
					? { displayName: draft.displayName }
					: undefined;

		const reply = retry
			? await command.retry<Schema['Bucket']>()
			: await command.run<Schema['Bucket']>({
					method   : mode === 'create' ? 'POST' : mode === 'edit' ? 'PATCH' : 'DELETE',
					path     : mode === 'create' ? '/buckets' : '/buckets/' + id.value,
					revision : revision.value,
					body,
				});

		if (!reply) return;
		form.value = null;

		if (reply.location) await router.push(reply.location);
		else if (mode === 'create') await router.push('/buckets/' + reply.data.id);
		else if (mode === 'delete') await router.push('/buckets');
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
				<RouterLink v-if="id" class="crumb" to="/buckets"><ArrowLeft :size="15" aria-hidden="true" /> Бакеты</RouterLink>
				<h1 id="view-title">{{ id ? (bucket?.displayName ?? 'Бакет') : 'Бакеты' }}</h1>
				<p v-if="bucket">
					Имя в S3 <code>{{ bucket.name }}</code>
				</p>
			</div>
			<button v-if="!id && full" class="button primary" type="button" data-testid="bucket-add" @click="begin('create')">
				<Plus :size="17" aria-hidden="true" /> Создать бакет
			</button>
			<StatusBadge v-if="bucket" :state="bucket.state" />
		</header>
		<section v-if="form && full" class="panel">
			<header class="panel-head">
				<h2>{{ form === 'create' ? 'Новый логический бакет' : form === 'edit' ? 'Изменить название' : 'Удалить конфигурацию бакета' }}</h2>
			</header>
			<form class="panel-section" @submit.prevent="apply()">
				<div v-if="form !== 'delete'" class="field-grid">
					<label v-if="form === 'create'" class="field"
						>Имя в S3<input
							v-model.trim="draft.name"
							minlength="3"
							maxlength="63"
							required
							pattern="[a-z0-9][a-z0-9.\-]+[a-z0-9]"
							data-testid="bucket-name"
						/><small>Имя используется клиентами S3 и сохраняется после создания.</small></label
					>
					<label class="field"
						>Отображаемое название<input v-model.trim="draft.displayName" required maxlength="120" data-testid="bucket-display-name"
					/></label>
					<label v-if="form === 'create'" class="field"
						>Конфликт копий<select v-model="draft.conflictMode">
							<option value="primary_site">Приоритет primary-площадки</option>
							<option value="time_order">Последнее изменение</option>
						</select></label
					>
				</div>
				<p v-else>
					Удаляется конфигурация «{{ bucket?.displayName }}» в s3-hydra. Физические бакеты и их объекты сохраняются. Сервер проверит привязки и
					незавершённые обязательства.
				</p>
				<div v-if="revision && bucket && revision !== bucket.revision" class="state-panel">
					<span>Текущее название: {{ bucket.displayName }}</span
					><button
						class="button small"
						type="button"
						@click="
							revision = bucket.revision;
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
					@retry="apply(true)"
					@discard="
						command.discard();
						current.refresh();
					"
				/>
				<div class="actions">
					<button
						class="button"
						:class="form === 'delete' ? 'danger' : 'primary'"
						type="submit"
						:disabled="command.busy.value || !!command.pending.value"
						data-testid="bucket-submit"
					>
						{{ form === 'delete' ? 'Удалить конфигурацию' : 'Сохранить бакет' }}</button
					><button class="button" type="button" @click="form = null">Закрыть</button>
				</div>
			</form>
		</section>
		<section v-if="!id" class="panel">
			<QueryState
				:loading="list.loading.value"
				:error="list.error.value"
				:empty="!list.data.value?.items.length"
				text="Создайте логический бакет и подключите к нему источники хранения."
				@retry="list.error.value?.code === 'PageCursorExpired' ? pager.page(null) : list.refresh()"
			/>
			<div v-if="list.data.value?.items.length" class="scroll-table" role="region" tabindex="0" aria-label="Список бакетов">
				<table class="record-table">
					<thead>
						<tr>
							<th scope="col">Бакет</th>
							<th scope="col">Готовность</th>
							<th scope="col">Подтверждённые возможности</th>
						</tr>
					</thead>
					<tbody>
						<tr v-for="row in list.data.value.items" :key="row.id">
							<td>
								<RouterLink :to="'/buckets/' + row.id">{{ row.displayName }}</RouterLink
								><small
									><code>{{ row.name }}</code></small
								>
							</td>
							<td><StatusBadge :state="row.state" /></td>
							<td>{{ row.capabilities.available.length }}</td>
						</tr>
					</tbody>
				</table>
			</div>
			<Pagination :next="list.data.value?.nextCursor" :started="!!pager.cursor.value" :size="list.data.value?.items.length ?? 0" @page="pager.page" />
		</section>
		<template v-else>
			<QueryState :loading="current.loading.value" :error="current.error.value" :empty="!bucket" @retry="current.refresh()" />
			<template v-if="bucket">
				<div v-if="bucket.reason" class="inline-notice">{{ bucket.reason }}</div>
				<nav class="section-tabs" aria-label="Разделы бакета">
					<RouterLink :to="{ path: route.path }" :class="{ selected: tab === 'bindings' }">Привязки S3</RouterLink>
					<RouterLink :to="{ path: route.path, query: { tab: 'policy' } }" :class="{ selected: tab === 'policy' }">Политика и возможности</RouterLink>
					<div v-if="full" class="toolbar">
						<button class="button small" type="button" @click="begin('edit')">Изменить название</button
						><button class="button small" type="button" @click="begin('delete')">Удалить конфигурацию</button>
					</div>
				</nav>
				<BucketBindings v-if="tab === 'bindings'" :key="bucket.id" :bucket="bucket" :full="full" />
				<BucketPolicy v-else :key="bucket.id" :bucket="bucket" :full="full" />
			</template>
		</template>
	</section>
</template>

<style scoped>
	h1 {
		overflow-wrap: break-word;
		min-width: 0;
	}
</style>
