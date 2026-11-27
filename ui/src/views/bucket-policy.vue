<script setup lang="ts">
	import { computed, reactive, ref } from 'vue';
	import { useRouter } from 'vue-router';

	import { useCommand } from '../api/command';
	import { useQuery } from '../api/query';
	import CommandNotice from '../components/CommandNotice.vue';
	import QueryState from '../components/QueryState.vue';
	import StatusBadge from '../components/StatusBadge.vue';
	import { label, time } from '../presentation';
	import type { components } from '../../generated/management';

	type Schema = components['schemas'];
	type Native = Schema['NativeSettings'];
	type Field = keyof Native;

	const props    = defineProps<{ bucket: Schema['Bucket']; full: boolean }>();
	const router   = useRouter();
	const path     = computed(() => '/buckets/' + props.bucket.id + '/policy');
	const query    = useQuery<Schema['BucketPolicy']>(path, ['bucket', 'source', 'operation', 'capability']);
	const current  = query.data;
	const form     = ref(false);
	const revision = ref<string>();
	const saved    = ref<Schema['BucketPolicyConfiguration']>();
	const draft    = reactive<Schema['BucketPolicyConfiguration']>({ conflictMode: 'primary_site', importExistingVersions: false, nativeAuditInterval: '24h' });
	const command  = useCommand();
	const invalid  = ref('');
	const editors = reactive<Record<Field, { action: 'keep' | 'set' | 'clear'; json: string }>>({
		cors       : { action: 'keep', json: '' },
		lifecycle  : { action: 'keep', json: '' },
		objectLock : { action: 'keep', json: '' },
	});
	const specs: { field: Field; title: string; capability: Schema['CapabilityName']; example: string }[] = [
		{ field: 'cors', title: 'CORS', capability: 'cors', example: '{"rules":[]}' },
		{ field: 'lifecycle', title: 'Жизненный цикл', capability: 'lifecycle', example: '{"rules":[]}' },
		{ field: 'objectLock', title: 'Object Lock', capability: 'object_lock', example: '{"enabled":true,"defaultRetention":null}' },
	];

	function applyNative(patch: Schema['BucketPolicyPatch']): boolean {
		const settings: Record<string, unknown> = {};

		for (const { field, title } of specs) {
			const editor = editors[field];

			if (editor.action === 'keep') continue;
			if (editor.action === 'clear') {
				settings[field] = null;
				continue;
			}

			try {
				const value: unknown = JSON.parse(editor.json);

				if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('object');
				settings[field] = value;
			} catch {
				invalid.value = title + ': укажите JSON-объект.';

				return false;
			}
		}

		if (Object.keys(settings).length) patch.nativeSettings = settings as Native;
		return true;
	}

	function begin() {
		if (!current.value) return;
		revision.value = current.value.revision;
		saved.value    = current.value.desired;

		Object.assign(draft, current.value.desired);

		for (const { field, example } of specs) {
			const value = current.value.desired.nativeSettings?.[field];
			editors[field].action = 'keep';
			editors[field].json   = value ? JSON.stringify(value, null, 2) : example;
		}

		command.discard();
		invalid.value = '';
		form.value    = true;
	}

	async function apply(replay = false) {
		invalid.value = '';

		const baseline = saved.value;

		if (!baseline) return;

		const patch: Schema['BucketPolicyPatch'] = {};

		if (!replay) {
			if (draft.conflictMode !== baseline.conflictMode) patch.conflictMode = draft.conflictMode;
			if (draft.partitionBackground !== baseline.partitionBackground) patch.partitionBackground = draft.partitionBackground;
			if (draft.versioningMode !== baseline.versioningMode) patch.versioningMode = draft.versioningMode;
			if (draft.importExistingVersions !== baseline.importExistingVersions) patch.importExistingVersions = draft.importExistingVersions;
			if (draft.nativeAuditInterval !== baseline.nativeAuditInterval) patch.nativeAuditInterval = draft.nativeAuditInterval;
			if (!applyNative(patch)) return;
			if (!Object.keys(patch).length) {
				form.value = false;

				return;
			}
		}

		const result = replay ? await command.retry() : await command.run({ method: 'PATCH', path: path.value, body: patch, revision: revision.value });

		if (!result) return;
		form.value = false;

		if (result.location) await router.push(result.location);
	}
</script>

<template>
	<section class="page">
		<section class="panel">
			<header class="panel-head">
				<div>
					<h2>Политика хранения</h2>
					<p>Подтверждение по каждому источнику сохраняется отдельно.</p>
				</div>
				<button v-if="full && current && !form" type="button" class="button" data-testid="policy-edit" @click="begin">Изменить политику</button>
			</header>
			<QueryState :loading="query.loading.value" :error="query.error.value" :empty="!current" @retry="query.refresh()" />
			<div v-if="current && !form" class="panel-section">
				<dl class="detail-grid">
					<div>
						<dt>Конфликт копий</dt>
						<dd>{{ current.desired.conflictMode === 'primary_site' ? 'Приоритет primary-площадки' : 'Последнее изменение' }}</dd>
					</div>
					<div>
						<dt>Желаемое версионирование</dt>
						<dd>
							{{
								current.desired.versioningMode === 'enabled'
									? 'Включено'
									: current.desired.versioningMode === 'disabled'
										? 'Отключено'
										: 'По конфигурации'
							}}
						</dd>
					</div>
					<div>
						<dt>Импорт существующей истории</dt>
						<dd>{{ current.desired.importExistingVersions ? 'Включён' : 'Отключён' }}</dd>
					</div>
					<div>
						<dt>Интервал аудита</dt>
						<dd>{{ current.desired.nativeAuditInterval }}</dd>
					</div>
				</dl>
				<div class="actions">
					<StatusBadge :state="current.applyState" /><RouterLink v-if="current.operationId" :to="'/operations/' + current.operationId"
						>Операция применения</RouterLink
					>
				</div>
				<p v-if="current.reason" class="muted">{{ current.reason }}</p>
			</div>
			<form v-if="form && full" class="panel-section" @submit.prevent="apply()">
				<div class="field-grid">
					<label class="field"
						>Конфликт копий<select v-model="draft.conflictMode" data-testid="policy-conflict">
							<option value="primary_site">Приоритет primary-площадки</option>
							<option value="time_order">Последнее изменение</option>
						</select></label
					>
					<label class="field"
						>Фон при разрыве связи<select v-model="draft.partitionBackground">
							<option value="defer">Ожидать согласования</option>
							<option value="local_primary">На локально известной primary</option>
						</select></label
					>
					<label class="field"
						>Версионирование<select v-model="draft.versioningMode" :disabled="!bucket.capabilities.available.includes('versioning')">
							<option :value="undefined">По конфигурации</option>
							<option value="enabled">Включено</option>
							<option value="disabled">Отключено</option>
						</select></label
					>
					<label class="field">Интервал native-аудита<input v-model.trim="draft.nativeAuditInterval" required /></label>
					<label class="check"><input v-model="draft.importExistingVersions" type="checkbox" /> Импортировать существующие версии</label>
				</div>
				<details class="native-policy">
					<summary>Настройки на физических S3</summary>
					<div v-for="{ field, title, capability } in specs" :key="field" class="field-grid">
						<label class="field"
							>{{ title
							}}<select v-model="editors[field].action">
								<option value="keep">Без изменений</option>
								<option value="set" :disabled="!bucket.capabilities.available.includes(capability)">Задать стандартную конфигурацию</option>
								<option value="clear" :disabled="!current?.desired.nativeSettings?.[field]">Прекратить управление</option></select
							><small v-if="!bucket.capabilities.available.includes(capability)">Поддержка всеми источниками пока не подтверждена.</small></label
						>
						<label v-if="editors[field].action === 'set'" class="field"
							>Конфигурация {{ title }}<textarea v-model="editors[field].json" class="mono" required spellcheck="false"></textarea>
						</label>
					</div>
				</details>
				<p v-if="invalid" class="form-error" role="alert">{{ invalid }}</p>
				<div v-if="current && revision !== current.revision" class="state-panel">
					<span
						>Текущее состояние: {{ current.desired.conflictMode === 'primary_site' ? 'Приоритет primary' : 'Последнее изменение' }}, ревизия
						<code>{{ current.revision }}</code
						>.</span
					><button
						class="button small"
						type="button"
						@click="
							revision = current.revision;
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
					@reload="query.refresh()"
					@retry="apply(true)"
					@discard="
						command.discard();
						query.refresh();
					"
				/>
				<div class="actions">
					<button type="submit" class="button primary" :disabled="command.busy.value || !!command.pending.value" data-testid="policy-save">
						Сохранить политику</button
					><button type="button" class="button" @click="form = false">Закрыть</button>
				</div>
			</form>
			<div v-if="current?.appliedSources.length" class="scroll-table" role="region" aria-label="Применение по источникам" tabindex="0">
				<table class="record-table">
					<thead>
						<tr>
							<th scope="col">Источник</th>
							<th scope="col">Применение</th>
							<th scope="col">Фактическое состояние</th>
							<th scope="col">Последняя проверка</th>
						</tr>
					</thead>
					<tbody>
						<tr v-for="row in current.appliedSources" :key="row.sourceId">
							<td>
								<RouterLink :to="'/sources/' + row.sourceId"
									><code>{{ row.sourceId }}</code></RouterLink
								>
							</td>
							<td>
								<StatusBadge :state="row.state" /><small>{{ row.reason }}</small>
							</td>
							<td>
								{{
									row.actual?.versioningMode === 'enabled'
										? 'Версионирование включено'
										: row.actual?.versioningMode === 'disabled'
											? 'Версионирование отключено'
											: 'Нет сведений о версионировании'
								}}
								<details v-if="row.actual?.nativeSettings">
									<summary>Параметры на S3</summary>
									<pre class="mono">{{ JSON.stringify(row.actual.nativeSettings, null, 2) }}</pre>
								</details>
							</td>
							<td>{{ time(row.actualCheckedAt) }}</td>
						</tr>
					</tbody>
				</table>
			</div>
		</section>
		<section class="panel">
			<header class="panel-head">
				<h2>Возможности бакета</h2>
				<span class="pill">Подтверждено {{ bucket.capabilities.available.length }}</span>
			</header>
			<div v-if="bucket.capabilities.decisions.length" class="scroll-table" role="region" aria-label="Возможности бакета" tabindex="0">
				<table class="record-table">
					<thead>
						<tr>
							<th scope="col">Возможность</th>
							<th scope="col">Состояние</th>
							<th scope="col">Доказательство</th>
						</tr>
					</thead>
					<tbody>
						<tr v-for="row in bucket.capabilities.decisions" :key="row.capability">
							<td>
								<code>{{ row.capability }}</code
								><small v-if="bucket.capabilities.used.includes(row.capability)">Используется</small>
							</td>
							<td><StatusBadge :state="row.state" /></td>
							<td>
								{{ row.reason }}<small v-if="row.sourceIds.length">Источников: {{ row.sourceIds.length }}</small>
							</td>
						</tr>
					</tbody>
				</table>
			</div>
			<div v-else class="empty-state">{{ label('unknown') }}</div>
		</section>
	</section>
</template>

<style scoped>
	.native-policy {
		padding: 0.7rem 0;
	}
	.native-policy .field-grid {
		margin-top: 0.7rem;
	}
</style>
