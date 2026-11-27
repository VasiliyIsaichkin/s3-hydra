<script setup lang="ts">
	import { computed, ref } from 'vue';

	import { useQuery } from '../api/query';
	import { useRecoveryAction, useRecoveryRevision } from './recovery-actions';
	import RecoveryCommandError from './recovery-command-error.vue';
	import { validReason } from './recovery-contract';
	import RecoveryQueryError from './recovery-query-error.vue';
	import RecoveryReason from './recovery-reason.vue';
	import RecoveryRevision from './recovery-revision.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props                               = defineProps<{ site: Schemas['Site']; editable: boolean; blocked: boolean }>();
	const path                                = computed(() => '/sites/' + props.site.id + '/rejoin');
	const { data, loading, error, refresh }   = useQuery<Schemas['RejoinOptions']>(path, ['site', 'status', 'operation']);
	const { revision, ready, review }         = useRecoveryRevision(() => data.value?.siteRevision);
	const { pending, locked, notice, submit } = useRecoveryAction(refresh);
	const choice                              = ref<Schemas['RejoinChoice'] | ''>('');
	const reason                              = ref('');
	const labels                              = { journal: 'Продолжить по журналу', snapshot: 'Снимок со сверкой S3' };
	const modes = {
		connected              : 'Обмен идёт',
		autonomous             : 'Автономный режим',
		manual_rejoin_required : 'Требуется решение оператора',
	};
	const option = computed(() => data.value?.options.find(({ choice: id }) => id === choice.value));
	const enabled = computed(
		() =>
			props.editable && !props.blocked && !loading.value && !error.value && ready.value && Boolean(option.value?.available) && validReason(reason.value),
	);

	async function rejoin() {
		if (!enabled.value || !choice.value || !revision.value) return;

		const body: Schemas['RejoinRequest'] = { choice: choice.value, siteRevision: revision.value, reason: reason.value.trim() };

		await submit(path.value, body, revision.value);
	}
</script>

<template>
	<section class="panel panel-pad">
		<h2>Варианты возвращения</h2>
		<RecoveryQueryError v-if="error" :error="error" @retry="refresh" />
		<p v-if="loading && !data" role="status">Загрузка условий возвращения…</p>
		<template v-if="data">
			<p>
				<span class="pill">{{ modes[data.mode] }}</span>
			</p>
			<p class="muted">
				Ожидающие локальные операции сохраняются. В очереди
				<strong>{{ data.localPendingCountLowerBound ? 'не менее ' : '' }}{{ data.localPendingCount }}</strong
				>. Порог автоматического возвращения <strong>{{ data.manualReviewAfter }}</strong
				>.
			</p>
			<dl class="field-grid">
				<div v-for="variant in data.options" :key="variant.choice">
					<dt>{{ labels[variant.choice] }}</dt>
					<dd>
						<strong>{{ variant.available ? 'Доступно' : 'Недоступно' }}</strong>
						<p class="muted">{{ variant.reason }}</p>
					</dd>
				</div>
			</dl>
			<form v-if="editable" @submit.prevent="rejoin">
				<RecoveryRevision :revision="revision" :current="data.siteRevision" :loading="loading || locked || Boolean(error)" @review="review" />
				<div class="field-grid">
					<label class="field">
						Способ возвращения
						<select v-model="choice" data-testid="recovery-rejoin-choice" :disabled="locked" required>
							<option disabled value="">Выберите способ</option>
							<option v-for="variant in data.options" :key="variant.choice" :disabled="!variant.available" :value="variant.choice">
								{{ labels[variant.choice] }}
							</option>
						</select>
					</label>
					<RecoveryReason v-model="reason" test-id="recovery-rejoin-reason" label="Причина решения" :disabled="locked" />
				</div>
				<RecoveryCommandError v-bind="notice" />
				<div class="actions">
					<button type="submit" class="button primary" data-testid="recovery-rejoin-submit" :disabled="!enabled || locked">
						{{ pending ? 'Отправляем…' : 'Начать возвращение' }}
					</button>
				</div>
			</form>
		</template>
	</section>
</template>
