<script setup lang="ts">
	import { computed, ref } from 'vue';
	import { RouterLink, useRouter } from 'vue-router';

	import { useQuery } from '../api/query';
	import { useRecoveryAction, useRecoveryRevision } from './recovery-actions';
	import RecoveryCommandError from './recovery-command-error.vue';
	import { isRecoveryId, validReason } from './recovery-contract';
	import RecoveryQueryError from './recovery-query-error.vue';
	import RecoveryReason from './recovery-reason.vue';
	import RecoveryRevision from './recovery-revision.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props                                                        = defineProps<{ id: string; editable: boolean }>();
	const router                                                       = useRouter();
	const uploadId                                                     = ref(props.id);
	const target                                                       = ref('');
	const reason                                                       = ref('');
	const path                                                         = computed(() => (props.id ? '/uploads/' + props.id : null));
	const actionQuery                                                  = (endpoint: string) => computed(() => (props.id && props.editable ? endpoint : null));
	const { data, loading, error, refresh }                            = useQuery<Schemas['MultipartOwnership']>(path, ['operation', 'status', 'site']);
	const { data: sites, error: sitesError, refresh: refreshSites }    = useQuery<Schemas['SitePage']>(actionQuery('/sites?pageSize=1000'), ['site']);
	const { data: status, error: statusError, refresh: refreshStatus } = useQuery<Schemas['Status']>(actionQuery('/status'), ['status', 'site']);
	const { revision, ready, review }                                  = useRecoveryRevision(() => data.value?.revision);
	const { pending, locked, notice, submit }                          = useRecoveryAction(refresh);

	const states = {
		creating   : 'Создаётся',
		open       : 'Открыта',
		paused     : 'Приостановлена',
		completing : 'Завершается',
		completed  : 'Завершена',
		aborting   : 'Прерывается',
		aborted    : 'Прервана',
	};
	const handoffStates  = { draining: 'Ожидание завершения запросов', granted: 'Ожидание проверки получателем', accepted: 'Передача подтверждена' };
	const availableSites = computed(() => sites.value?.items.filter(({ id, mode }) => id !== data.value?.ownerSiteId && mode !== 'registered') ?? []);
	const blocked = computed(() => {
		if (!data.value) return '';
		if (!status.value) return 'Ожидается состояние локальной площадки.';
		if (data.value.ownerSiteId !== status.value.siteId) return 'Откройте панель на площадке-владельце загрузки.';
		if (!['open', 'paused'].includes(data.value.state)) return 'Передать можно открытую или приостановленную загрузку.';
		if (data.value.handoff && data.value.handoff.state !== 'accepted') return 'Передача уже выполняется. Следите за текущей операцией.';
		if (sites.value && !availableSites.value.length) return 'Нет другой площадки в runtime roster.';
		return '';
	});
	const enabled = computed(
		() =>
			props.editable &&
			Boolean(data.value) &&
			!blocked.value &&
			ready.value &&
			!loading.value &&
			!error.value &&
			!sitesError.value &&
			!statusError.value &&
			availableSites.value.some(({ id }) => id === target.value) &&
			validReason(reason.value),
	);

	function openUpload() {
		const id = uploadId.value.trim().toLowerCase();

		if (isRecoveryId(id)) void router.push('/recovery/uploads/' + id);
	}

	async function handoff() {
		if (!enabled.value || !path.value || !revision.value) return;

		const body: Schemas['MultipartHandoffRequest'] = { targetSiteId: target.value, reason: reason.value.trim() };

		await submit(path.value + '/handoff', body, revision.value);
	}
</script>

<template>
	<section class="panel panel-pad">
		<h2>Поиск multipart-загрузки</h2>
		<form class="toolbar" @submit.prevent="openUpload">
			<label class="field">
				UUID логической загрузки
				<input v-model="uploadId" data-testid="recovery-upload-id" spellcheck="false" autocomplete="off" required />
			</label>
			<button type="submit" class="button" :disabled="!isRecoveryId(uploadId.trim())" data-testid="recovery-upload-open">Открыть загрузку</button>
		</form>
	</section>
	<section v-if="id" class="panel panel-pad">
		<div class="toolbar">
			<h2>Владение загрузкой</h2>
			<button type="button" class="button" :disabled="loading" @click="refresh">Обновить</button>
		</div>
		<RecoveryQueryError v-if="error" :error="error" @retry="refresh" />
		<p v-if="loading && !data" role="status">Загрузка состояния…</p>
		<template v-if="data">
			<dl class="field-grid">
				<div>
					<dt>Бакет</dt>
					<dd>
						<RouterLink :to="'/buckets/' + data.bucketId">{{ data.bucketId }}</RouterLink>
					</dd>
				</div>
				<div>
					<dt>Владелец</dt>
					<dd>
						<RouterLink :to="'/sites/' + data.ownerSiteId">{{ data.ownerSiteId }}</RouterLink>
					</dd>
				</div>
				<div>
					<dt>Эпоха владельца</dt>
					<dd>{{ data.ownerEpoch }}</dd>
				</div>
				<div>
					<dt>Состояние</dt>
					<dd>{{ states[data.state] }}</dd>
				</div>
				<div>
					<dt>Отправка новых запросов</dt>
					<dd>{{ data.dispatchClosed ? 'Закрыта' : 'Открыта' }}</dd>
				</div>
				<div v-if="data.handoff">
					<dt>Передача</dt>
					<dd>
						<RouterLink :to="'/operations/' + data.handoff.id">{{ handoffStates[data.handoff.state] }}</RouterLink>
						<p v-if="data.handoff.reason" class="muted">{{ data.handoff.reason }}</p>
					</dd>
				</div>
				<div v-if="data.handoff">
					<dt>Получатель</dt>
					<dd>
						<RouterLink :to="'/sites/' + data.handoff.targetSiteId">{{ data.handoff.targetSiteId }}</RouterLink>
					</dd>
				</div>
			</dl>
			<form v-if="editable" @submit.prevent="handoff">
				<h3>Передача загрузки</h3>
				<p class="muted">Получатель проверяет части и опорную S3-копию. Неизвестный исход запроса или недоступная копия продлевают ожидание.</p>
				<RecoveryQueryError v-if="sitesError" :error="sitesError" @retry="refreshSites" />
				<RecoveryQueryError v-if="statusError" :error="statusError" @retry="refreshStatus" />
				<p v-if="blocked" class="muted" role="status">{{ blocked }}</p>
				<RecoveryRevision :revision="revision" :current="data.revision" :loading="loading || locked || Boolean(error)" @review="review" />
				<div class="field-grid">
					<label class="field">
						Новая площадка-владелец
						<select v-model="target" data-testid="recovery-handoff-target" :disabled="locked" required>
							<option disabled value="">Выберите площадку</option>
							<option v-for="site in availableSites" :key="site.id" :value="site.id">{{ site.name }}</option>
						</select>
					</label>
					<RecoveryReason v-model="reason" test-id="recovery-handoff-reason" label="Причина передачи" :disabled="locked" />
				</div>
				<RecoveryCommandError v-bind="notice" />
				<div class="actions">
					<button type="submit" class="button primary" data-testid="recovery-handoff-submit" :disabled="locked || !enabled">
						{{ pending ? 'Отправляем…' : 'Передать загрузку' }}
					</button>
				</div>
			</form>
		</template>
	</section>
</template>
