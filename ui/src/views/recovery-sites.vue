<script setup lang="ts">
	import { computed } from 'vue';
	import { RouterLink, useRouter } from 'vue-router';

	import { useQuery } from '../api/query';
	import RecoveryQueryError from './recovery-query-error.vue';
	import RecoveryRejoin from './recovery-rejoin.vue';
	import RecoveryReplacement from './recovery-replacement.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props                                                                                = defineProps<{ section: 'rejoin' | 'replacement'; site: string; editable: boolean }>();
	const router                                                                               = useRouter();
	const { data: sites, loading: sitesLoading, error: sitesError, refresh: refreshSites }     = useQuery<Schemas['SitePage']>('/sites?pageSize=1000', ['site']);
	const { data: status, loading: statusLoading, error: statusError, refresh: refreshStatus } = useQuery<Schemas['Status']>('/status', ['status', 'site']);
	const {
		data: reconstruction,
		error: reconstructionError,
		refresh: refreshReconstruction,
	} = useQuery<Schemas['S3ReconstructionStatus']>('/recovery/s3', ['status', 'operation']);
	const sitePath                          = computed(() => (props.site ? '/sites/' + props.site : null));
	const { data, error, loading, refresh } = useQuery<Schemas['Site']>(sitePath, ['site']);

	const selectable = computed(() => sites.value?.items.filter(({ id }) => id !== status.value?.siteId || id === props.site) ?? []);
	const blocked = computed(() => {
		if (!status.value || statusLoading.value || statusError.value || !data.value || !reconstruction.value || reconstructionError.value) {
			return 'Ожидается состояние локальной площадки.';
		}

		if (data.value.id === status.value.siteId) return 'Выберите удалённую площадку. Локальная площадка выполняет команду.';
		if (data.value.mode === 'registered') return 'Площадку необходимо добавить в runtime roster и настроить mTLS.';
		if (reconstruction.value?.state === 'inert') return 'Восстановление из S3 приостанавливает межплощадочные команды.';
		return '';
	});

	function selectSite(event: Event) {
		const id = (event.target as HTMLSelectElement).value;

		void router.replace({ path: '/recovery', query: { tab: props.section, site: id || undefined } });
	}
</script>

<template>
	<section class="panel panel-pad">
		<h2>{{ section === 'replacement' ? 'Замена площадки после потери базы' : 'Возврат площадки с сохранённой базой' }}</h2>
		<RecoveryQueryError v-if="sitesError" :error="sitesError" @retry="refreshSites" />
		<RecoveryQueryError v-if="statusError" :error="statusError" @retry="refreshStatus" />
		<RecoveryQueryError v-if="reconstructionError" :error="reconstructionError" @retry="refreshReconstruction" />
		<p v-if="!sites && sitesLoading" role="status">Загрузка площадок…</p>
		<label v-else class="field">
			Удалённая площадка
			<select :value="site" data-testid="recovery-site" @change="selectSite">
				<option value="">Выберите площадку</option>
				<option v-for="item in selectable" :key="item.id" :value="item.id">{{ item.name }}{{ item.primary ? ' · primary' : '' }}</option>
				<option v-if="site && !selectable.some(({ id }) => id === site)" :value="site">{{ site }}</option>
			</select>
		</label>
		<p v-if="sites && !selectable.length" class="empty-state">Удалённых площадок в списке нет.</p>
		<RecoveryQueryError v-if="error" :error="error" @retry="refresh" />
		<p v-if="loading && !data" role="status">Загрузка сведений о площадке…</p>
		<div v-if="data" class="toolbar">
			<RouterLink :to="'/sites/' + data.id">{{ data.name }}</RouterLink>
			<span v-if="data.primary" class="pill">Primary site</span>
			<code>{{ data.id }}</code>
		</div>
		<p v-if="data?.replication?.pendingReason" class="muted">{{ data.replication.pendingReason }}</p>
		<p v-if="data && blocked" class="muted">{{ blocked }}</p>
	</section>
	<RecoveryRejoin
		v-if="section === 'rejoin' && data && data.id !== status?.siteId && data.mode !== 'registered'"
		:key="data.id"
		:site="data"
		:editable="editable"
		:blocked="Boolean(blocked || loading || error)"
	/>
	<RecoveryReplacement
		v-else-if="section === 'replacement'"
		:key="site"
		:site="data"
		:local-site-id="status?.siteId"
		:sites="sites?.items ?? []"
		:editable="editable"
		:blocked="Boolean(blocked || loading || error)"
		@refresh-site="refresh"
	/>
</template>
