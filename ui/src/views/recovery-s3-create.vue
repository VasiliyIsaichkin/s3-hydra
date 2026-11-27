<script setup lang="ts">
	import { computed, ref, shallowReactive } from 'vue';
	import { RouterLink } from 'vue-router';

	import { useQuery } from '../api/query';
	import { useRecoveryAction, useRecoveryRevision } from './recovery-actions';
	import RecoveryCommandError from './recovery-command-error.vue';
	import { previewPlanProblem, validReason, type PreviewBucket } from './recovery-contract';
	import RecoveryQueryError from './recovery-query-error.vue';
	import RecoveryReason from './recovery-reason.vue';
	import RecoveryRevision from './recovery-revision.vue';
	import RecoveryS3Sources from './recovery-s3-sources.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];
	type BucketPlan = { entry: PreviewBucket | null; ready: boolean; required: string[] };

	const props = defineProps<{ revision: string; available: boolean }>();
	const emit  = defineEmits<{ refresh: [] }>();
	const {
		data: buckets,
		loading: bucketsLoading,
		error: bucketsError,
		refresh: refreshBuckets,
	} = useQuery<Schemas['BucketPage']>('/buckets?pageSize=65', ['bucket']);
	const {
		data: sources,
		loading: sourcesLoading,
		error: sourcesError,
		refresh: refreshSources,
	} = useQuery<Schemas['SourcePage']>('/sources?pageSize=1000', ['source']);
	const { revision: reviewed, ready, review } = useRecoveryRevision(() => props.revision);
	const { pending, locked, notice, submit }   = useRecoveryAction(() => emit('refresh'));
	const reason                                = ref('');
	const plans                                 = shallowReactive(new Map<string, BucketPlan>());
	const entries = computed(() =>
		(buckets.value?.items ?? []).flatMap(({ id }) => {
			const entry = plans.get(id)?.entry;

			return entry ? [entry] : [];
		}),
	);
	const assigned = computed(() => {
		const owners = new Map<string, string>();

		for (const entry of entries.value) for (const id of entry.sourceOrder) owners.set(id, entry.bucketId);
		return owners;
	});
	const problem = computed(() => {
		const items = buckets.value?.items;

		if (!items) return '';
		if (!items.length) return 'Создайте логические бакеты и настройте источники.';
		if (items.length > 64 || buckets.value?.nextCursor) return 'Сервер требует полный набор бакетов. За одну проверку поддерживается до 64 бакетов.';
		if (items.some(({ id }) => !plans.get(id)?.ready)) return 'Ожидаются актуальные привязки всех бакетов.';
		if (entries.value.length !== items.length) return 'Выберите политику для каждого бакета.';

		const required = new Map(items.map(({ id }) => [id, plans.get(id)!.required]));
		const issue = previewPlanProblem(
			items.map(({ id }) => id),
			required,
			entries.value,
		);
		const messages = {
			bucketSet       : 'Выберите все настроенные бакеты.',
			sourceOrder     : 'Для каждого бакета укажите от 1 до 32 источников.',
			bindingMissing  : 'Включите каждый подключённый источник.',
			sourceDuplicate : 'Физический источник может входить только в один бакет.',
		};

		return issue ? messages[issue] : '';
	});
	const enabled = computed(
		() =>
			props.available &&
			ready.value &&
			Boolean(buckets.value && sources.value) &&
			!problem.value &&
			!bucketsLoading.value &&
			!sourcesLoading.value &&
			!bucketsError.value &&
			!sourcesError.value &&
			validReason(reason.value, true),
	);

	function updatePlan(id: string, plan: BucketPlan) {
		plans.set(id, plan);
	}

	async function preview() {
		if (!enabled.value || !reviewed.value) return;

		const body: Schemas['S3RecoveryPreviewRequest'] = { buckets: entries.value, reason: reason.value.trim() };

		await submit('/recovery/s3/previews', body, reviewed.value);
	}
</script>

<template>
	<section class="panel panel-pad">
		<h2>Новая предварительная проверка</h2>
		<p class="muted">Проверка читает S3 и готовит результаты сравнения. Каталог публикуется отдельной командой.</p>
		<RecoveryQueryError v-if="bucketsError" :error="bucketsError" @retry="refreshBuckets" />
		<RecoveryQueryError v-if="sourcesError" :error="sourcesError" @retry="refreshSources" />
		<p v-if="(bucketsLoading && !buckets) || (sourcesLoading && !sources)" role="status">Загрузка бакетов и источников…</p>
		<p v-if="buckets && !buckets.items.length"><RouterLink to="/buckets">Перейти к настройке бакетов</RouterLink></p>
		<form @submit.prevent="preview">
			<RecoveryRevision :revision="reviewed" :current="revision" :loading="!available || locked" @review="review" />
			<template v-if="buckets && sources && buckets.items.length <= 64 && !buckets.nextCursor">
				<RecoveryS3Sources
					v-for="bucket in buckets.items"
					:key="bucket.id"
					:bucket="bucket"
					:sources="sources"
					:assigned="assigned"
					:locked="locked"
					@update="updatePlan(bucket.id, $event)"
				/>
			</template>
			<p v-if="problem" class="muted" role="status">{{ problem }}</p>
			<RecoveryReason v-model="reason" test-id="recovery-s3-preview-reason" label="Причина предварительной проверки" :disabled="locked" utf8 />
			<RecoveryCommandError v-bind="notice" />
			<div class="actions">
				<button type="submit" class="button primary" data-testid="recovery-s3-preview-submit" :disabled="locked || !enabled">
					{{ pending ? 'Отправляем…' : 'Запустить предварительную проверку' }}
				</button>
			</div>
		</form>
	</section>
</template>
