<script setup lang="ts">
	import { computed } from 'vue';
	import { RouterLink, useRoute } from 'vue-router';

	import { useSession } from '../api/session';
	import RecoveryCompaction from './recovery-compaction.vue';
	import { isRecoveryId } from './recovery-contract';
	import RecoveryS3Preview from './recovery-s3-preview.vue';
	import RecoveryS3 from './recovery-s3.vue';
	import RecoverySites from './recovery-sites.vue';
	import RecoverySnapshots from './recovery-snapshots.vue';
	import RecoveryUpload from './recovery-upload.vue';

	const tabs = [
		{ id: 'rejoin', label: 'Возврат площадки' },
		{ id: 'snapshots', label: 'Снимки' },
		{ id: 'compaction', label: 'Компактизация' },
		{ id: 'replacement', label: 'Замена площадки' },
		{ id: 's3', label: 'Восстановление из S3' },
		{ id: 'uploads', label: 'Multipart' },
	] as const;

	const route     = useRoute();
	const { state } = useSession();
	const editable  = computed(() => state.verified && state.session?.user.role === 'full_access');
	const resourceId = computed(() => {
		const id = route.params.id;

		return typeof id === 'string' && isRecoveryId(id) ? id.toLowerCase() : '';
	});
	const section = computed(() => {
		const detail = /^\/recovery\/(snapshots|s3|uploads)\//.exec(route.path)?.[1];

		return detail ?? tabs.find(({ id }) => id === route.query.tab)?.id ?? 'rejoin';
	});
	const site = computed(() => (typeof route.query.site === 'string' && isRecoveryId(route.query.site) ? route.query.site.toLowerCase() : ''));
</script>

<template>
	<div class="page">
		<header class="page-head"><h1>Восстановление</h1></header>
		<nav class="toolbar recovery-tabs" aria-label="Процедуры восстановления">
			<RouterLink
				v-for="tab in tabs"
				:key="tab.id"
				:to="{ path: '/recovery', query: { tab: tab.id, site: tab.id === 'rejoin' || tab.id === 'replacement' ? site || undefined : undefined } }"
				custom
				v-slot="{ href, navigate }"
			>
				<a :href="href" :aria-current="section === tab.id ? 'page' : undefined" :data-testid="'recovery-tab-' + tab.id" @click="navigate">{{
					tab.label
				}}</a>
			</RouterLink>
		</nav>
		<div v-if="state.session" :key="state.generation" class="recovery-view">
			<p v-if="route.params.id && !resourceId" class="empty-state" role="status">Введите действительный UUID ресурса.</p>
			<RecoverySites v-else-if="section === 'rejoin' || section === 'replacement'" :section="section" :site="site" :editable="editable" />
			<RecoverySnapshots v-else-if="section === 'snapshots'" :key="resourceId" :id="resourceId" :editable="editable" />
			<RecoveryCompaction v-else-if="section === 'compaction'" :editable="editable" />
			<RecoveryS3Preview v-else-if="section === 's3' && resourceId" :key="resourceId" :id="resourceId" :editable="editable" />
			<RecoveryS3 v-else-if="section === 's3'" :editable="editable" />
			<RecoveryUpload v-else :key="resourceId" :id="resourceId" :editable="editable" />
		</div>
	</div>
</template>

<style scoped>
	.recovery-tabs {
		flex-wrap: wrap;
		row-gap: 0.45rem;
	}

	.recovery-tabs a {
		display: inline-flex;
		align-items: center;
		min-height: 2.5rem;
		padding-inline: 0.75rem;
		border: 1px solid transparent;
		border-radius: 0.45rem;
	}

	.recovery-tabs [aria-current='page'] {
		border-color: var(--accent);
		background: var(--accent-soft);
		text-decoration: none;
	}

	.recovery-view {
		display: grid;
		gap: 1rem;
		min-width: 0;
	}

	.recovery-view :deep(.panel-pad > form) {
		padding: 0;
	}

	.recovery-view
		:deep(.panel-pad > :where(p, dl, form, details, .field, .scroll-table, .toolbar) + :where(p, dl, form, details, .field, .scroll-table, .toolbar)) {
		margin-top: 0.65rem;
	}

	.recovery-view :deep(dt) {
		color: var(--muted);
		font-size: var(--size-small);
	}

	.recovery-view :deep(dd) {
		margin-top: 0.2rem;
		overflow-wrap: anywhere;
	}
</style>
