<script setup lang="ts">
	import { computed, ref } from 'vue';
	import { RouterLink } from 'vue-router';

	import { count } from '../presentation';
	import { useRecoveryAction, useRecoveryRevision } from './recovery-actions';
	import RecoveryCommandError from './recovery-command-error.vue';
	import { recoveryResolution } from './recovery-contract';
	import RecoveryReason from './recovery-reason.vue';
	import RecoveryRevision from './recovery-revision.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props          = defineProps<{ conflict: Schemas['S3RecoveryConflict']; path: string; editable: boolean; available: boolean; revision?: string }>();
	const emit           = defineEmits<{ refresh: [] }>();
	const candidate      = ref('');
	const reason         = ref('');
	const reviewed       = useRecoveryRevision(() => props.revision);
	const sourceRevision = reviewed.revision;
	const { pending, locked, notice, submit } = useRecoveryAction<Schemas['S3RecoveryPreview']>(
		() => emit('refresh'),
		() => {
			candidate.value = '';
			reason.value    = '';

			emit('refresh');
		},
	);
	const draft   = computed(() => (sourceRevision.value ? recoveryResolution(props.conflict, candidate.value, sourceRevision.value, reason.value) : null));
	const enabled = computed(() => props.editable && props.available && reviewed.ready.value && Boolean(draft.value));

	async function resolve() {
		if (enabled.value && draft.value) await submit(props.path + '/resolutions', draft.value, draft.value.previewRevision);
	}
</script>

<template>
	<article class="conflict" data-testid="recovery-s3-conflict">
		<h3>
			<bdi>{{ conflict.keyDisplay }}</bdi>
		</h3>
		<p>
			<RouterLink :to="'/buckets/' + conflict.bucketId">Бакет {{ conflict.bucketId }}</RouterLink>
		</p>
		<p v-if="conflict.selectedCandidateId">
			Выбрана копия <code>{{ conflict.selectedCandidateId }}</code>
		</p>
		<p v-else class="muted">Ожидается выбор копии.</p>
		<p v-if="conflict.lossConfirmationRequired" class="muted">Для применения потребуется согласие на потерю отличающихся неверсионируемых данных.</p>
		<details>
			<summary>Точные байты ключа (Base64) и сведения о копиях</summary>
			<code>{{ conflict.keyBase64 }}</code>
			<div class="scroll-table">
				<table class="record-table">
					<thead>
						<tr>
							<th scope="col">Источник</th>
							<th scope="col">Кандидат</th>
							<th scope="col">Содержимое</th>
							<th scope="col">Время изменения, мкс UTC</th>
						</tr>
					</thead>
					<tbody>
						<tr v-for="item in conflict.candidates" :key="item.id">
							<td>
								<RouterLink :to="'/sources/' + item.sourceId">{{ item.sourceId }}</RouterLink>
							</td>
							<td>
								<code>{{ item.id }}</code>
							</td>
							<td>{{ item.deleteMarker ? 'Маркер удаления' : count(item.bytes) + ' байт' }}</td>
							<td>{{ item.nativeLastModifiedUs ?? 'Неизвестно' }}</td>
						</tr>
					</tbody>
				</table>
			</div>
		</details>
		<form v-if="editable && conflict.candidates.length" @submit.prevent="resolve">
			<RecoveryRevision v-if="candidate" :revision="sourceRevision" :current="revision" :loading="!available || locked" @review="reviewed.review" />
			<div class="field-grid">
				<label class="field">
					Копия для каталога
					<select v-model="candidate" data-testid="recovery-s3-candidate" :disabled="locked" required>
						<option value="" disabled>Выберите копию</option>
						<option v-for="item in conflict.candidates" :key="item.id" :value="item.id">
							{{ item.sourceId }} · {{ item.deleteMarker ? 'маркер удаления' : count(item.bytes) + ' байт' }}
						</option>
					</select>
				</label>
				<RecoveryReason v-model="reason" test-id="recovery-s3-resolution-reason" label="Причина выбора копии" :disabled="locked" />
			</div>
			<RecoveryCommandError v-bind="notice" />
			<div class="actions">
				<button type="submit" class="button" data-testid="recovery-s3-resolve" :disabled="locked || !enabled">
					{{ pending ? 'Отправляем…' : 'Сохранить решение' }}
				</button>
			</div>
		</form>
	</article>
</template>

<style scoped>
	.conflict {
		margin-top: 0.9rem;
		padding-top: 0.8rem;
		border-top: 1px solid var(--line);
		overflow-wrap: anywhere;
	}

	.conflict form {
		margin-top: 0.65rem;
	}
</style>
