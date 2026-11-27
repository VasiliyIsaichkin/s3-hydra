<script setup lang="ts">
	import { Plus } from '@lucide/vue';
	import { computed, reactive, ref } from 'vue';
	import { useRouter } from 'vue-router';

	import { useCommand } from '../api/command';
	import { useQuery } from '../api/query';
	import CommandNotice from '../components/CommandNotice.vue';
	import Pagination from '../components/Pagination.vue';
	import QueryState from '../components/QueryState.vue';
	import StatusBadge from '../components/StatusBadge.vue';
	import { count, time } from '../presentation';
	import type { components } from '../../generated/management';

	type Schema = components['schemas'];
	type Binding = Schema['SourceBinding'];

	const props  = defineProps<{ bucket: Schema['Bucket']; full: boolean }>();
	const router = useRouter();
	const page   = ref<string | null>(null);
	const base   = computed(() => '/buckets/' + props.bucket.id + '/sources');
	const bindings = useQuery<Schema['BindingPage']>(
		computed(() => base.value + '?pageSize=30' + (page.value ? '&cursor=' + encodeURIComponent(page.value) : '')),
		['bucket', 'source', 'capability', 'operation'],
	);
	const sources        = useQuery<Schema['SourcePage']>('/sources?pageSize=100', ['source', 'operation']);
	const action         = ref<'attach' | 'edit' | 'reconcile' | 'detach' | null>(null);
	const draft          = reactive({ sourceId: '', revision: undefined as string | undefined, readPriority: '', observeExternal: true, scanInterval: '86400s' });
	const command        = useCommand();
	const original       = ref<Binding>();
	const current        = computed(() => bindings.data.value?.items.find((item) => item.sourceId === draft.sourceId));
	const latestRevision = computed(() => (action.value === 'attach' ? props.bucket.revision : current.value?.revision));
	const rowName        = (sourceId: string) => sources.data.value?.items.find((source) => source.id === sourceId)?.name ?? sourceId;
	const choices        = computed(() => sources.data.value?.items.filter((source) => !bindings.data.value?.items.some((row) => row.sourceId === source.id)) ?? []);

	function begin(mode: 'attach' | 'edit' | 'reconcile' | 'detach', row?: Binding) {
		action.value   = mode;
		original.value = row;

		Object.assign(draft, {
			sourceId        : row?.sourceId ?? '',
			revision        : row?.revision ?? props.bucket.revision,
			readPriority    : row ? (row.readPriority?.toString() ?? '') : bindings.data.value?.items.length === 0 && page.value === null ? '0' : '',
			observeExternal : row?.observeExternal ?? true,
			scanInterval    : row?.scanInterval ?? '86400s',
		});

		command.discard();
	}

	async function save(retry = false) {
		const mode = action.value;

		if (!mode) return;

		const config = {
			observeExternal : draft.observeExternal,
			readPriority    : draft.readPriority === '' ? null : Number(draft.readPriority),
			scanInterval    : draft.scanInterval,
		};
		const baseline                      = original.value;
		const edits: Schema['BindingPatch'] = {};

		if (mode === 'edit' && baseline) {
			if (config.observeExternal !== baseline.observeExternal) edits.observeExternal = config.observeExternal;
			if (config.readPriority !== baseline.readPriority) edits.readPriority = config.readPriority;
			if (config.scanInterval !== baseline.scanInterval) edits.scanInterval = config.scanInterval;
			if (!retry && !Object.keys(edits).length) {
				action.value = null;

				return;
			}
		}

		const path = mode === 'attach' ? base.value : base.value + '/' + draft.sourceId + (mode === 'reconcile' ? '/reconcile' : '');
		const reply = retry
			? await command.retry()
			: await command.run({
					method: mode === 'detach' ? 'DELETE' : mode === 'edit' ? 'PATCH' : 'POST',
					path,
					revision : draft.revision,
					body     : mode === 'attach' ? { sourceId: draft.sourceId, ...config } : mode === 'edit' ? edits : mode === 'reconcile' ? {} : undefined,
				});

		if (!reply) return;
		action.value = null;

		if (reply.location) await router.push(reply.location);
	}
</script>

<template>
	<section class="panel">
		<header class="panel-head">
			<div>
				<h2>Привязки S3</h2>
				<p>Чтение начинается с основного S3. При отказе используются резервные источники.</p>
			</div>
			<button v-if="full" type="button" class="button primary" data-testid="binding-add" @click="begin('attach')">
				<Plus :size="16" aria-hidden="true" /> Добавить привязку
			</button>
		</header>
		<form v-if="action && full" class="panel-section" @submit.prevent="save()">
			<h3>{{ { attach: 'Новая привязка', edit: 'Изменить привязку', reconcile: 'Сверить привязку', detach: 'Снять привязку' }[action] }}</h3>
			<p v-if="action === 'detach'">
				Источник «{{ rowName(draft.sourceId) }}» перестанет входить в этот логический бакет. Сервер проверит primary и обязательства копирования.
			</p>
			<p v-else-if="action === 'reconcile'">Сверка «{{ rowName(draft.sourceId) }}» будет выполнена в текущем режиме наблюдения.</p>
			<div v-else class="field-grid">
				<label v-if="action === 'attach'" class="field"
					>Источник<select v-model="draft.sourceId" required data-testid="binding-source">
						<option value="">Выберите источник</option>
						<option v-for="row in choices" :key="row.id" :value="row.id">{{ row.name }}</option></select
					><RouterLink to="/sources">Управление источниками</RouterLink></label
				>
				<label class="field"
					>Приоритет чтения<input
						v-model="draft.readPriority"
						type="text"
						inputmode="numeric"
						pattern="[0-9]*"
						maxlength="9"
						placeholder="Автоматически"
						data-testid="binding-priority"
					/><small>Укажите 0 для основного S3. Положительное число задаёт порядок резерва.</small></label
				>
				<label class="check"><input v-model="draft.observeExternal" type="checkbox" data-testid="binding-observe" /> Наблюдать внешние изменения</label>
				<label class="field"
					>Интервал сверки<input v-model.trim="draft.scanInterval" required placeholder="86400s" data-testid="binding-interval" /><small
						>Интервал после завершения предыдущей сверки.</small
					></label
				>
			</div>
			<div v-if="latestRevision && latestRevision !== draft.revision" class="state-panel">
				<span>Привязки изменились. Текущий приоритет: {{ current?.readPriority ?? 'авто' }}.</span
				><button
					type="button"
					class="button small"
					@click="
						draft.revision = latestRevision;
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
				@reload="bindings.refresh()"
				@retry="save(true)"
				@discard="
					command.discard();
					bindings.refresh();
				"
			/>
			<div class="actions">
				<button
					class="button"
					:class="action === 'detach' ? 'danger' : 'primary'"
					type="submit"
					:disabled="command.busy.value || !!command.pending.value"
					data-testid="binding-submit"
				>
					{{ action === 'detach' ? 'Снять привязку' : action === 'reconcile' ? 'Начать сверку' : 'Сохранить привязку' }}</button
				><button class="button" type="button" @click="action = null">Закрыть</button>
			</div>
		</form>
		<QueryState
			:loading="bindings.loading.value"
			:error="bindings.error.value"
			:empty="!bindings.data.value?.items.length"
			text="Добавьте основной источник и, при необходимости, резервные."
			@retry="bindings.error.value?.code === 'PageCursorExpired' ? (page = null) : bindings.refresh()"
		/>
		<div v-if="bindings.data.value?.items.length" class="scroll-table" role="region" tabindex="0" aria-label="Привязки S3">
			<table class="record-table">
				<thead>
					<tr>
						<th scope="col">Источник</th>
						<th scope="col">Чтение</th>
						<th scope="col">Состояние</th>
						<th scope="col">Наблюдение</th>
						<th v-if="full" scope="col">Действия</th>
					</tr>
				</thead>
				<tbody>
					<tr v-for="row in bindings.data.value.items" :key="row.sourceId" data-testid="binding-row">
						<td>
							<RouterLink :to="'/sources/' + row.sourceId">{{ rowName(row.sourceId) }}</RouterLink
							><small v-if="row.reason">{{ row.reason }}</small>
						</td>
						<td>{{ row.readPriority === 0 ? 'Основной S3' : row.readPriority === null ? 'Автоматически' : 'Резерв ' + row.readPriority }}</td>
						<td>
							<StatusBadge :state="row.state" /><small v-if="row.compatibility?.blocked">{{
								row.compatibility.missing.map((item) => item.feature).join(', ')
							}}</small>
						</td>
						<td>
							<span data-testid="observer-mode">{{ row.observeExternal ? 'Включено' : 'Выключено' }}</span>
							<details v-if="row.observeExternal && row.observer">
								<summary>База и расписание</summary>
								<dl class="detail-grid">
									<div>
										<dt>База наблюдения</dt>
										<dd>{{ row.observer.baselineReady ? 'Готова' : 'Готовится' }}</dd>
									</div>
									<div>
										<dt>Точка продолжения</dt>
										<dd>{{ row.observer.checkpoint ? 'Есть' : 'Нет' }}</dd>
									</div>
									<div>
										<dt>Следующая сверка</dt>
										<dd>{{ time(row.observer.nextRunAt) }}</dd>
									</div>
									<div>
										<dt>Последняя сверка</dt>
										<dd>{{ time(row.observer.lastSuccessfulScan) }}</dd>
									</div>
									<div>
										<dt>Подтверждено изменений</dt>
										<dd>{{ count(row.observer.changesConfirmed) }}</dd>
									</div>
								</dl>
								<small v-if="row.observer.error">{{ row.observer.error }}</small>
							</details>
						</td>
						<td v-if="full">
							<div class="toolbar">
								<button class="button small" type="button" data-testid="binding-edit" @click="begin('edit', row)">Изменить</button>
								<button class="button small" type="button" @click="begin('reconcile', row)">Сверить</button>
								<button class="button small" type="button" @click="begin('detach', row)">Снять</button>
							</div>
						</td>
					</tr>
				</tbody>
			</table>
		</div>
		<Pagination :next="bindings.data.value?.nextCursor" :started="!!page" :size="bindings.data.value?.items.length ?? 0" @page="page = $event" />
	</section>
</template>
