<script setup lang="ts">
	import { computed, ref } from 'vue';

	import { useQuery } from '../api/query';
	import { useRecoveryAction } from './recovery-actions';
	import RecoveryCommandError from './recovery-command-error.vue';
	import { validReason } from './recovery-contract';
	import RecoveryQueryError from './recovery-query-error.vue';
	import RecoveryReason from './recovery-reason.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props                             = defineProps<{ editable: boolean }>();
	const path                              = '/recovery/compaction';
	const { data, loading, error, refresh } = useQuery<Schemas['RecoveryCompaction']>(path, ['operation', 'status', 'site']);
	const statusPath                        = computed(() => (props.editable ? '/recovery/s3' : null));
	const {
		data: reconstruction,
		error: reconstructionError,
		refresh: refreshReconstruction,
	} = useQuery<Schemas['S3ReconstructionStatus']>(statusPath, ['status', 'operation']);
	const reason                              = ref('');
	const { pending, locked, notice, submit } = useRecoveryAction();
	const enabled = computed(
		() =>
			props.editable &&
			Boolean(data.value && reconstruction.value?.nativeWorkEnabled) &&
			!loading.value &&
			!error.value &&
			!reconstructionError.value &&
			validReason(reason.value),
	);

	async function compact() {
		if (enabled.value) await submit(path, { reason: reason.value.trim() } satisfies Schemas['RecoveryCompactionRequest']);
	}
</script>

<template>
	<section class="panel panel-pad">
		<div class="toolbar">
			<h2>Компактизация журнала</h2>
			<button type="button" class="button" :disabled="loading" @click="refresh">Обновить</button>
		</div>
		<RecoveryQueryError v-if="error" :error="error" @retry="refresh" />
		<p v-if="loading && !data" role="status">Загрузка состояния журнала…</p>
		<template v-if="data">
			<dl class="field-grid">
				<div>
					<dt>Минимальный срок хранения для replay</dt>
					<dd>{{ data.retention }}</dd>
				</div>
				<div>
					<dt>Снимки, байт</dt>
					<dd>{{ data.retainedSnapshotBytes }}</dd>
				</div>
				<div>
					<dt>Блокировки очистки (pins)</dt>
					<dd>{{ data.countsLowerBound && data.pins === '1000' ? 'не менее ' : '' }}{{ data.pins }}</dd>
				</div>
				<div>
					<dt>Сжатые идентификаторы событий</dt>
					<dd>{{ data.countsLowerBound && data.compactIdentities === '1000' ? 'не менее ' : '' }}{{ data.compactIdentities }}</dd>
				</div>
			</dl>
			<p class="muted">
				Рабочий процесс проверяет срок хранения, покрытие снимком, applied ACK и блокировки очистки. История объектов и локальные ожидающие операции
				сохраняются.
			</p>
			<template v-if="editable">
				<RecoveryQueryError v-if="reconstructionError" :error="reconstructionError" @retry="refreshReconstruction" />
				<p v-if="reconstruction?.state === 'inert'" class="muted">Команда недоступна, пока установка восстанавливается из S3.</p>
				<form @submit.prevent="compact">
					<RecoveryReason v-model="reason" test-id="recovery-compaction-reason" label="Причина компактизации" :disabled="locked" />
					<RecoveryCommandError v-bind="notice" />
					<div class="actions">
						<button type="submit" class="button primary" data-testid="recovery-compaction-submit" :disabled="locked || !enabled">
							{{ pending ? 'Отправляем…' : 'Запустить компактизацию' }}
						</button>
					</div>
				</form>
			</template>
		</template>
	</section>
</template>
