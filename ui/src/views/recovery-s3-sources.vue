<script setup lang="ts">
	import { computed, ref, watch } from 'vue';
	import { RouterLink } from 'vue-router';

	import { useQuery } from '../api/query';
	import { isRecoveryId, type PreviewBucket } from './recovery-contract';
	import RecoveryQueryError from './recovery-query-error.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props                             = defineProps<{ bucket: Schemas['Bucket']; sources: Schemas['SourcePage']; assigned: ReadonlyMap<string, string>; locked: boolean }>();
	const emit                              = defineEmits<{ update: [plan: { entry: PreviewBucket | null; ready: boolean; required: string[] }] }>();
	const { data, error, loading, refresh } = useQuery<Schemas['BindingPage']>('/buckets/' + props.bucket.id + '/sources?pageSize=33', ['bucket', 'source']);
	const policy                            = ref<PreviewBucket['policy'] | ''>('');
	const importHistory                     = ref(false);
	const sourceOrder                       = ref<string[]>([]);
	const adding                            = ref('');
	const manualId                          = ref('');
	const required = computed(() =>
		[...(data.value?.items ?? [])]
			.filter(({ state }) => state !== 'detached')
			.sort((a, b) => (a.readPriority ?? Number.MAX_SAFE_INTEGER) - (b.readPriority ?? Number.MAX_SAFE_INTEGER) || a.sourceId.localeCompare(b.sourceId))
			.map(({ sourceId }) => sourceId),
	);
	const missing   = computed(() => required.value.filter((id) => !sourceOrder.value.includes(id)));
	const names     = computed(() => new Map(props.sources.items.map(({ id, name }) => [id, name])));
	const available = computed(() => props.sources.items.filter(({ id }) => isAvailable(id)));
	const plan = computed(() => {
		const entry: PreviewBucket | null = policy.value
			? {
					bucketId      : props.bucket.id,
					policy        : policy.value,
					importHistory : importHistory.value,
					sourceOrder   : [...sourceOrder.value],
				}
			: null;

		return { entry, ready: Boolean(data.value) && !error.value && !loading.value, required: required.value };
	});

	let seeded = false;

	watch(data, (page) => {
		if (page && !seeded) {
			seeded            = true;
			sourceOrder.value = [...required.value];
		}
	});

	watch(plan, (value) => emit('update', value), { immediate: true });

	function isAvailable(id: string) {
		const assigned = props.assigned.get(id);

		return isRecoveryId(id) && !sourceOrder.value.includes(id) && (!assigned || assigned === props.bucket.id);
	}

	function add(raw: string) {
		const id = raw.trim().toLowerCase();

		if (!props.locked && sourceOrder.value.length < 32 && isAvailable(id)) {
			sourceOrder.value.push(id);
			adding.value   = '';
			manualId.value = '';
		}
	}

	function move(from: number, to: number) {
		if (props.locked || to < 0 || to >= sourceOrder.value.length) return;

		const [id] = sourceOrder.value.splice(from, 1);

		if (id) sourceOrder.value.splice(to, 0, id);
	}
</script>

<template>
	<fieldset class="recovery-sources" :disabled="locked">
		<legend>
			{{ bucket.displayName }} <code>{{ bucket.name }}</code>
		</legend>
		<RecoveryQueryError v-if="error" :error="error" @retry="refresh" />
		<p v-if="loading && !data" role="status">Загрузка привязок…</p>
		<p v-if="data?.nextCursor || required.length > 32" class="error-text" role="status">Сервер поддерживает до 32 источников на бакет.</p>
		<div class="field-grid">
			<label class="field">
				Правило выбора при расхождении
				<select v-model="policy" :data-testid="'recovery-s3-policy-' + bucket.id" required>
					<option disabled value="">Выберите правило</option>
					<option value="source_priority">По заданному порядку источников</option>
					<option value="native_last_modified">По времени изменения в S3</option>
					<option value="manual">Выбор оператора</option>
				</select>
			</label>
			<label
				><input v-model="importHistory" type="checkbox" :data-testid="'recovery-s3-history-' + bucket.id" /> Импортировать доступную историю
				S3-версий</label
			>
		</div>
		<h3>Порядок источников</h3>
		<p v-if="!sourceOrder.length && data" class="empty-state">Добавьте источник. <RouterLink to="/sources">Настроить источники</RouterLink></p>
		<ol v-else class="ordered-sources" :data-testid="'recovery-s3-source-order-' + bucket.id">
			<li v-for="(id, index) in sourceOrder" :key="id">
				<div class="toolbar">
					<RouterLink :to="'/sources/' + id">{{ names.get(id) ?? id }}</RouterLink>
					<div class="toolbar">
						<button
							type="button"
							class="button small"
							:aria-label="'Выше: ' + (names.get(id) ?? id)"
							:disabled="index === 0"
							@click="move(index, index - 1)"
						>
							Выше
						</button>
						<button
							type="button"
							class="button small"
							:aria-label="'Ниже: ' + (names.get(id) ?? id)"
							:disabled="index + 1 === sourceOrder.length"
							@click="move(index, index + 1)"
						>
							Ниже
						</button>
						<button
							v-if="!required.includes(id)"
							type="button"
							class="button small"
							:aria-label="'Убрать: ' + (names.get(id) ?? id)"
							@click="sourceOrder.splice(index, 1)"
						>
							Убрать
						</button>
					</div>
				</div>
			</li>
		</ol>
		<div v-if="missing.length" class="toolbar">
			<p class="muted" role="status">У бакета появились новые привязки. Добавьте их и проверьте порядок.</p>
			<button type="button" class="button" @click="sourceOrder.push(...missing)">Добавить привязки</button>
		</div>
		<div v-if="available.length && sourceOrder.length < 32" class="toolbar">
			<label class="field">
				Дополнительный источник
				<select v-model="adding" :data-testid="'recovery-s3-source-pick-' + bucket.id">
					<option value="">Выберите источник</option>
					<option v-for="item in available" :key="item.id" :value="item.id">{{ item.name }} · {{ item.bucketName }}</option>
				</select>
			</label>
			<button type="button" class="button" :disabled="!adding" :data-testid="'recovery-s3-source-add-' + bucket.id" @click="add(adding)">Добавить</button>
		</div>
		<div v-if="sources.nextCursor && sourceOrder.length < 32" class="toolbar">
			<label class="field">Источник из следующих страниц по UUID<input v-model="manualId" autocomplete="off" spellcheck="false" /></label>
			<button type="button" class="button" :disabled="!isAvailable(manualId.trim().toLowerCase())" @click="add(manualId)">Добавить по UUID</button>
		</div>
	</fieldset>
</template>

<style scoped>
	.recovery-sources {
		min-width: 0;
		margin-block: 0.8rem;
		padding: 0.8rem;
		border: 1px solid var(--line);
		border-radius: var(--radius);
	}

	.recovery-sources legend {
		max-width: 100%;
		overflow-wrap: anywhere;
		padding-inline: 0.3rem;
		font-weight: 600;
	}

	.ordered-sources .toolbar {
		margin-bottom: 0.25rem;
	}
</style>
