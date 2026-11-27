<script setup lang="ts">
	import { computed } from 'vue';
	import { RouterLink, useRoute } from 'vue-router';

	import { useSession } from '../api/session';
	import AccessList from './access-list.vue';
	import { accessTabs } from './access-model';

	const route      = useRoute();
	const { state }  = useSession();
	const current    = computed(() => accessTabs.find((tab) => tab.kind === route.params.section) ?? accessTabs[0]);
	const authorized = computed(() => state.session?.user.role === 'full_access');
</script>

<template>
	<section class="page access-page" data-testid="access-page">
		<header class="page-head"><h1>Доступ</h1></header>
		<template v-if="authorized">
			<nav class="access-tabs" aria-label="Управление доступом">
				<RouterLink v-for="tab in accessTabs" :key="tab.kind" :to="`/access/${tab.kind}`">{{ tab.label }}</RouterLink>
			</nav>
			<p v-if="!state.verified" class="empty-state" role="status">Проверяем доступ к этому разделу.</p>
			<AccessList :key="current.kind" :tab="current" :verified="state.verified" />
		</template>
		<p v-else class="empty-state" role="status">Для этого раздела требуется подтверждённый сеанс с полным доступом.</p>
	</section>
</template>

<style>
	.access-tabs {
		display: flex;
		flex-wrap: wrap;
		gap: 0.35rem 0.65rem;
	}
	.access-tabs a {
		display: inline-flex;
		align-items: center;
		min-height: 44px;
		padding: 0.45rem 0.7rem;
		border: 1px solid transparent;
		border-radius: var(--control-radius);
		text-decoration: none;
		color: var(--text-2);
	}
	.access-tabs a:hover {
		background: var(--surface-2);
	}
	.access-tabs a[aria-current='page'] {
		color: var(--accent);
		background: var(--accent-soft);
		border-color: var(--line);
		font-weight: 600;
	}
	.access-list {
		min-inline-size: 0;
	}
	.access-toolbar,
	.access-grant-head,
	.access-list-feedback {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		justify-content: space-between;
		gap: 0.65rem;
	}
	.access-list-feedback {
		padding: 0.75rem 1.25rem;
	}
	.access-list .record-table th[scope='row'] {
		font-weight: 400;
		text-align: start;
		background: inherit;
		color: var(--text);
	}
	.access-list .record-table small {
		display: block;
		margin-block-start: 0.25rem;
	}
	.access-list .record-table p {
		margin: 0;
	}
	.access-list .record-table :is(th, td) {
		vertical-align: top;
	}
	.access-actions-cell {
		min-inline-size: 10rem;
	}
	.access-list .actions,
	.access-dialog .actions {
		flex-wrap: wrap;
	}
	.access-list .actions {
		margin-block-start: 0;
	}
	.access-list .n-button,
	.access-dialog .n-button {
		min-block-size: 32px;
	}
	.access-list .n-button--primary-type,
	.access-dialog .n-button--primary-type {
		color: var(--accent-ink);
	}
	.access-break {
		overflow-wrap: anywhere;
	}
	.access-details summary {
		cursor: pointer;
	}
	.access-details ul {
		padding-inline-start: 1.1rem;
	}
	.access-dialog {
		inline-size: min(39rem, calc(100dvw - 1.5rem));
		max-block-size: calc(100dvh - 1.5rem);
		overflow: auto;
		padding: clamp(0.8rem, 3vw, 1.25rem);
	}
	.access-dialog h2 {
		margin-block: 0 0.9rem;
		font-size: 1.25rem;
	}
	.access-dialog :is(p, ul) {
		margin: 0;
	}
	.access-stack,
	.access-fields,
	.access-picker,
	.access-grants,
	.access-grant {
		display: grid;
		gap: 0.8rem;
		min-inline-size: 0;
	}
	.access-fields {
		padding: 0;
		border: 0;
		margin: 0;
	}
	.access-grants {
		border: 1px solid var(--line);
		border-radius: 0.45rem;
		padding: 0.75rem;
		margin: 0;
	}
	.access-grant {
		padding-block-end: 0.75rem;
		border-block-end: 1px solid var(--line);
	}
	.access-grant-head {
		align-items: start;
	}
	.access-check {
		display: inline-flex;
		min-inline-size: 0;
		min-block-size: 32px;
		align-items: center;
		gap: 0.5rem;
	}
	.access-permissions {
		display: grid;
		grid-template-columns: repeat(auto-fit, minmax(min(100%, 13rem), 1fr));
		gap: 0.5rem;
	}
	.access-secret-field {
		display: grid;
		justify-items: start;
		gap: 0.4rem;
		min-inline-size: 0;
	}
	.access-secret-field code {
		max-inline-size: 100%;
		user-select: text;
		padding: 0.35rem 0.5rem;
		border-radius: var(--control-radius);
		background: var(--surface-2);
	}
	.access-list [data-key-state='active'],
	.access-list [data-outcome='succeeded'] {
		color: var(--green);
		background: var(--green-wash);
	}
	.access-list [data-key-state='expired'],
	.access-list [data-key-state='revoked'],
	.access-list [data-outcome='denied'],
	.access-list [data-outcome='failed'] {
		color: var(--red);
		background: var(--red-wash);
	}
	@media (max-width: 680px) {
		.access-list .n-button,
		.access-dialog .n-button {
			min-block-size: 44px;
		}
	}
</style>
