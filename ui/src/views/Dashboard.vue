<script setup lang="ts">
	import { Activity, ArrowUpRight, ChevronRight, CircleCheck, Database, Network, TriangleAlert } from '@lucide/vue';
	import { computed, onScopeDispose, ref } from 'vue';
	import { RouterLink } from 'vue-router';

	import { useFeed } from '../api/feed';
	import { useQuery } from '../api/query';
	import QueryState from '../components/QueryState.vue';
	import StatusBadge from '../components/StatusBadge.vue';
	import { count, label, time } from '../presentation';
	import type { components } from '../../generated/management';

	type Schema = components['schemas'];
	type Item = Schema['OverviewAttentionItem'];

	const feed        = useFeed();
	const statusQuery = useQuery<Schema['Status']>('/status', ['status', 'site', 'source', 'operation']);
	const attention   = useQuery<Schema['OverviewAttention']>('/overview/attention', ['status', 'site', 'source', 'operation']);
	const status      = computed(() => statusQuery.data.value ?? feed.snapshot?.status);
	const items       = computed(() => (attention.data.value?.siteId === status.value?.siteId ? (attention.data.value?.items ?? []) : []));
	const selection   = ref<string | null>(null);
	const key         = (item: Item) => item.resourceType + ':' + item.resourceId;
	const selected    = computed(() => items.value.find((item) => key(item) === selection.value) ?? items.value[0]);
	const detailPath  = (item: Item) => '/' + { site: 'sites', source: 'sources', operation: 'operations' }[item.resourceType] + '/' + item.resourceId;
	const names       = { site: 'Площадка', source: 'Источник', operation: 'Операция' };
	const next        = { site: 'Открыть площадку', source: 'Открыть источник', operation: 'Открыть операцию' };
	const media       = window.matchMedia('(max-width: 680px)');
	const compact     = ref(media.matches);
	const resize      = () => (compact.value = media.matches);

	media.addEventListener('change', resize);
	onScopeDispose(() => media.removeEventListener('change', resize));
</script>

<template>
	<section class="page dashboard" aria-labelledby="view-title">
		<header class="page-head">
			<div>
				<h1 id="view-title">Обзор</h1>
				<p v-if="status">
					Состояние на <time :datetime="status.observedAt">{{ time(status.observedAt) }}</time>
				</p>
			</div>
			<StatusBadge
				v-if="status"
				:state="status.readiness"
				:text="status.readiness === 'ready' ? 'S3-тракт готов' : status.readiness === 'blocked' ? 'S3-тракт заблокирован' : 'S3-тракт в деградации'"
			/>
		</header>
		<div v-if="feed.connection !== 'live' && status" class="inline-notice" role="status">
			<TriangleAlert :size="17" aria-hidden="true" /> Показано последнее подтверждённое состояние.
		</div>
		<QueryState v-if="!status" :loading="statusQuery.loading.value" :error="statusQuery.error.value" :empty="true" @retry="statusQuery.refresh()" />
		<div v-if="status" class="overview-summary panel">
			<div class="summary-cell">
				<Database :size="18" aria-hidden="true" />
				<div>
					<p>Локальная база</p>
					<strong>{{ label(status.localStore) }}</strong>
				</div>
			</div>
			<div class="summary-cell">
				<Network :size="18" aria-hidden="true" />
				<div>
					<p>Обмен площадок</p>
					<strong>{{ label(status.replication.mode) }}</strong>
				</div>
			</div>
			<div class="summary-cell">
				<Activity :size="18" aria-hidden="true" />
				<div>
					<p>Факты к применению</p>
					<strong>{{ count(status.replication.pendingOperations, status.replication.countsLowerBound) }}</strong>
				</div>
			</div>
		</div>
		<div class="pane-grid">
			<section class="panel attention-panel" aria-labelledby="attention-title">
				<header class="panel-head">
					<div>
						<h2 id="attention-title">Требует внимания</h2>
						<p v-if="status?.reason">{{ status.reason }}</p>
					</div>
					<span v-if="items.length" class="pill">{{ attention.data.value?.hasMore ? '≥ ' : '' }}{{ items.length }}</span>
				</header>
				<QueryState
					:loading="attention.loading.value"
					:error="attention.error.value"
					:empty="!items.length"
					text="В последней сводке площадки нет проблем."
					@retry="attention.refresh()"
				/>
				<ul v-if="items.length" class="attention-list" data-testid="attention-items">
					<li v-for="item in items" :key="key(item)">
						<component
							:is="compact ? RouterLink : 'button'"
							v-bind="compact ? { to: detailPath(item) } : { type: 'button', 'aria-pressed': !!selected && key(selected) === key(item) }"
							class="attention-choice"
							:data-severity="item.severity"
							@click="selection = key(item)"
						>
							<TriangleAlert :size="19" class="attention-icon" aria-hidden="true" />
							<span
								><strong>{{ label(item.code) }}</strong
								><small
									><span>{{ names[item.resourceType] }}</span> <span>{{ label(item.label) }}</span></small
								></span
							>
							<ChevronRight :size="17" aria-hidden="true" />
						</component>
					</li>
				</ul>
				<p v-if="attention.data.value?.hasMore" class="panel-section muted">Показаны первые 24 причины по приоритету.</p>
			</section>
			<aside v-if="!compact || !selected" class="panel attention-details" aria-labelledby="detail-title">
				<header class="panel-head">
					<h2 id="detail-title">{{ selected ? 'Детали' : 'О площадке' }}</h2>
				</header>
				<div v-if="selected" class="panel-section">
					<StatusBadge
						:state="selected.severity === 'action_required' ? 'blocked' : 'degraded'"
						:text="selected.severity === 'action_required' ? 'Нужно действие' : 'Деградация'"
					/>
					<h3>{{ label(selected.code) }}</h3>
					<p class="muted">{{ label(selected.label) }}</p>
					<dl class="detail-grid">
						<div>
							<dt>Наблюдение</dt>
							<dd>{{ time(selected.observedAt ?? attention.data.value?.observedAt) }}</dd>
						</div>
						<div v-if="selected.retryNotBefore">
							<dt>Повтор после</dt>
							<dd>{{ time(selected.retryNotBefore) }}</dd>
						</div>
						<div>
							<dt>Код причины</dt>
							<dd>
								<code>{{ selected.code }}</code>
							</dd>
						</div>
					</dl>
					<RouterLink class="button primary" :to="detailPath(selected)"
						>{{ next[selected.resourceType] }} <ArrowUpRight :size="15" aria-hidden="true"
					/></RouterLink>
				</div>
				<div v-else-if="status" class="panel-section">
					<div class="meta-row">
						<CircleCheck v-if="!status.stale" :size="16" aria-hidden="true" />
						{{ status.stale ? 'Есть неподтверждённые данные' : 'Локальная сводка доступна' }}
					</div>
					<dl class="detail-grid">
						<div>
							<dt>Версия журнала</dt>
							<dd>{{ count(status.replication.publishedThrough) }}</dd>
						</div>
						<div>
							<dt>Конфликты</dt>
							<dd>{{ count(status.replication.pendingConflicts, status.replication.countsLowerBound) }}</dd>
						</div>
					</dl>
					<RouterLink class="button" to="/sites">Открыть площадки <ArrowUpRight :size="15" aria-hidden="true" /></RouterLink>
				</div>
			</aside>
		</div>
	</section>
</template>

<style scoped>
	.overview-summary {
		display: grid;
		grid-template-columns: repeat(3, minmax(0, 1fr));
	}
	.summary-cell {
		display: flex;
		gap: 0.72rem;
		align-items: center;
		padding: 1rem 1.15rem;
		min-width: 0;
	}
	.summary-cell + .summary-cell {
		border-left: 1px solid var(--line);
	}
	.summary-cell > svg,
	.attention-icon {
		color: var(--muted);
	}
	.summary-cell p {
		color: var(--muted);
		font-size: var(--size-small);
	}
	.summary-cell strong {
		font-size: var(--size-lead);
		font-weight: 600;
		font-variant-numeric: tabular-nums;
	}
	.attention-list {
		margin: 0;
		padding: 0;
		list-style: none;
	}
	.attention-choice {
		display: grid;
		grid-template-columns: auto minmax(0, 1fr) auto;
		align-items: center;
		gap: 0.85rem;
		text-align: left;
		color: var(--text);
		background: none;
		width: 100%;
		min-height: 50px;
		padding: 0.35rem 1.15rem;
		line-height: 1.28;
		text-decoration: none;
		border: 0;
		border-top: 1px solid var(--line);
	}
	.attention-choice small {
		display: block;
		color: var(--muted);
		overflow-wrap: anywhere;
	}
	.attention-choice[aria-pressed='true'] {
		background: var(--accent-soft);
		box-shadow: inset 2px 0 var(--accent);
	}
	.attention-choice:focus-visible {
		outline-offset: -3px;
	}
	.attention-choice:hover:not([aria-pressed='true']) {
		background: var(--surface-2);
	}
	.attention-choice[data-severity='action_required'] .attention-icon {
		color: var(--red);
	}
	.attention-choice[data-severity='degraded'] .attention-icon {
		color: var(--amber);
	}
	.attention-details h3 {
		margin-top: 0.65rem;
	}
	.attention-details dl {
		margin-block: 0.65rem 0.95rem;
	}
	@media (max-width: 680px) {
		.overview-summary {
			grid-template-columns: minmax(0, 1fr);
		}
		.summary-cell {
			padding: 0.65rem 0.8rem;
		}
		.summary-cell + .summary-cell {
			border-top: 1px solid var(--line);
			border-left: 0;
		}
	}
</style>
