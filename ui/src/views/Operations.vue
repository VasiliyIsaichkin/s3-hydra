<script setup lang="ts">
	import { ArrowLeft } from '@lucide/vue';
	import { computed } from 'vue';
	import { useRoute } from 'vue-router';

	import { usePagination } from '../api/pagination';
	import { useQuery } from '../api/query';
	import Pagination from '../components/Pagination.vue';
	import QueryState from '../components/QueryState.vue';
	import StatusBadge from '../components/StatusBadge.vue';
	import { count, label, percent, time } from '../presentation';
	import type { components } from '../../generated/management';

	type Schema = components['schemas'];

	const route = useRoute();
	const id    = computed(() => (typeof route.params.id === 'string' ? route.params.id : ''));
	const pager = usePagination('/operations');
	const list = useQuery<Schema['OperationPage']>(
		computed(() => (id.value ? null : pager.path.value)),
		['operation'],
	);
	const detail = useQuery<Schema['Operation']>(
		computed(() => (id.value ? '/operations/' + encodeURIComponent(id.value) : null)),
		['operation', 'site', 'source'],
	);
	const operation                     = detail.data;
	const done                          = computed(() => (operation.value ? percent(operation.value.progress.completedCount, operation.value.progress.totalCount) : null));
	const paths: Record<string, string> = { bucket: '/buckets/', source: '/sources/', site: '/sites/', operation: '/operations/', capability: '/sources/' };
</script>

<template>
	<section class="page" aria-labelledby="view-title" data-testid="operation-view">
		<header class="page-head">
			<div>
				<RouterLink v-if="id" class="crumb" to="/operations"><ArrowLeft :size="15" aria-hidden="true" /> Операции</RouterLink>
				<h1 id="view-title">{{ id ? (operation ? label(operation.kind) : 'Операция') : 'Операции' }}</h1>
				<p v-if="id">
					<code>{{ id }}</code>
				</p>
			</div>
			<StatusBadge v-if="operation" :state="operation.state" data-testid="operation-state" />
		</header>
		<section v-if="!id" class="panel">
			<QueryState
				:loading="list.loading.value"
				:error="list.error.value"
				:empty="!list.data.value?.items.length"
				text="Операции появятся после изменений и проверок."
				@retry="list.error.value?.code === 'PageCursorExpired' ? pager.page(null) : list.refresh()"
			/>
			<div v-if="list.data.value?.items.length" class="scroll-table" role="region" aria-label="Список операций" tabindex="0">
				<table class="record-table">
					<thead>
						<tr>
							<th scope="col">Операция</th>
							<th scope="col">Результат</th>
							<th scope="col">Этап</th>
							<th scope="col">Обновлено</th>
						</tr>
					</thead>
					<tbody>
						<tr v-for="item in list.data.value.items" :key="item.id">
							<td>
								<RouterLink :to="'/operations/' + item.id">{{ label(item.kind) }}</RouterLink
								><small
									><code>{{ item.id }}</code></small
								>
							</td>
							<td><StatusBadge :state="item.state" /></td>
							<td>{{ label(item.progress.phase) }}</td>
							<td>{{ time(item.updatedAt) }}</td>
						</tr>
					</tbody>
				</table>
			</div>
			<Pagination :next="list.data.value?.nextCursor" :started="!!pager.cursor.value" :size="list.data.value?.items.length ?? 0" @page="pager.page" />
		</section>
		<template v-else>
			<QueryState
				:loading="detail.loading.value"
				:error="detail.error.value"
				:empty="!operation"
				text="Операция пока не получена."
				@retry="detail.refresh()"
			/>
			<div v-if="operation" class="pane-grid">
				<section class="panel">
					<header class="panel-head"><h2>Выполнение</h2></header>
					<div class="panel-section">
						<dl class="detail-grid">
							<div>
								<dt>Этап</dt>
								<dd>{{ label(operation.progress.phase) }}</dd>
							</div>
							<div>
								<dt>Очистка</dt>
								<dd><StatusBadge :state="operation.progress.cleanupState" /></dd>
							</div>
							<div>
								<dt>Обработано</dt>
								<dd>
									{{ count(operation.progress.completedCount)
									}}<template v-if="operation.progress.totalCount"> из {{ count(operation.progress.totalCount) }}</template>
								</dd>
							</div>
							<div>
								<dt>Обработано байт</dt>
								<dd>{{ count(operation.progress.completedBytes) }}</dd>
							</div>
							<div v-if="operation.retryNotBefore">
								<dt>Повтор после</dt>
								<dd>{{ time(operation.retryNotBefore) }}</dd>
							</div>
							<div>
								<dt>Обновлено</dt>
								<dd>{{ time(operation.updatedAt) }}</dd>
							</div>
						</dl>
						<progress v-if="done !== null" class="operation-progress" aria-label="Прогресс операции" :value="done" max="100">{{ done }}%</progress>
						<p v-if="operation.reason" class="state-panel">{{ operation.reason }}</p>
						<ul v-if="operation.details?.length">
							<li v-for="(item, index) in operation.details" :key="index">
								<code>{{ item.capability }}</code> <span>{{ item.reason }}</span>
								<RouterLink v-if="item.sourceId" :to="'/sources/' + item.sourceId">Источник</RouterLink>
							</li>
						</ul>
					</div>
				</section>
				<section class="panel">
					<header class="panel-head"><h2>Изменения</h2></header>
					<div class="panel-section">
						<dl class="detail-grid">
							<div>
								<dt>Принято</dt>
								<dd>{{ time(operation.createdAt) }}</dd>
							</div>
							<div>
								<dt>Желаемая ревизия</dt>
								<dd>
									<code>{{ operation.desiredRevision ?? '—' }}</code>
								</dd>
							</div>
							<div>
								<dt>Применённая ревизия</dt>
								<dd>
									<code>{{ operation.appliedRevision ?? '—' }}</code>
								</dd>
							</div>
						</dl>
						<ul v-if="operation.targets.length">
							<li v-for="target in operation.targets" :key="target.resourceId">
								<RouterLink :to="paths[target.resourceType] + target.resourceId"
									><code>{{ target.resourceId }}</code></RouterLink
								>
							</li>
						</ul>
						<div class="actions" v-if="operation.kind === 's3_preview'">
							<RouterLink class="button primary" :to="'/recovery/s3/' + operation.id">Открыть предварительную проверку</RouterLink>
						</div>
					</div>
				</section>
			</div>
		</template>
	</section>
</template>

<style scoped>
	h1 {
		overflow-wrap: break-word;
		min-width: 0;
	}
	.operation-progress {
		display: block;
		width: 100%;
		height: 8px;
		accent-color: var(--accent);
		margin-block: 0.65rem;
	}
</style>
