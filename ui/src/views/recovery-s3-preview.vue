<script setup lang="ts">
	import { computed, ref, watch } from 'vue';
	import { RouterLink } from 'vue-router';

	import { useQuery } from '../api/query';
	import { count, label } from '../presentation';
	import { useRecoveryAction, useRecoveryRevision } from './recovery-actions';
	import RecoveryCommandError from './recovery-command-error.vue';
	import { validReason } from './recovery-contract';
	import RecoveryQueryError from './recovery-query-error.vue';
	import RecoveryReason from './recovery-reason.vue';
	import RecoveryRevision from './recovery-revision.vue';
	import RecoveryS3Conflict from './recovery-s3-conflict.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props                                                                = defineProps<{ id: string; editable: boolean }>();
	const path                                                                 = '/recovery/s3/previews/' + props.id;
	const topics                                                               = ['operation', 'status'];
	const { data, error, loading, refresh }                                    = useQuery<Schemas['S3RecoveryPreview']>(path, topics);
	const { data: reconstruction, error: statusError, refresh: refreshStatus } = useQuery<Schemas['S3ReconstructionStatus']>('/recovery/s3', topics);
	const cursors                                                              = ref<string[]>([]);
	const visibleStates                                                        = ['ready', 'conflicts', 'applying', 'applied', 'failed'];
	const listPath = computed(() => {
		if (!data.value || !visibleStates.includes(data.value.state)) return null;

		const cursor = cursors.value.at(-1);

		return path + '/conflicts?pageSize=24' + (cursor ? '&cursor=' + encodeURIComponent(cursor) : '');
	});
	const { data: page, error: pageError, loading: pageLoading, refresh: refreshPage } = useQuery<Schemas['S3RecoveryConflictPage']>(listPath, topics);
	const { revision, ready, review }                                                  = useRecoveryRevision(() => data.value?.revision);
	const reason                                                                       = ref('');
	const consent                                                                      = ref(false);
	const matchingPage                                                                 = computed(() => Boolean(page.value && page.value.previewId === props.id && page.value.revision === data.value?.revision));
	const losses                                                                       = computed(() => Boolean(matchingPage.value && page.value?.items.some(({ lossConfirmationRequired }) => lossConfirmationRequired)));
	const canResolve = computed(
		() =>
			props.editable &&
			['ready', 'conflicts'].includes(data.value?.state ?? '') &&
			reconstruction.value?.state === 'inert' &&
			reconstruction.value.nativeWorkEnabled === false &&
			matchingPage.value &&
			!loading.value &&
			!error.value &&
			!pageLoading.value &&
			!pageError.value &&
			!statusError.value,
	);
	const { pending, locked, notice, submit } = useRecoveryAction(refreshReview);
	const countsReady = computed(
		() =>
			data.value &&
			(!data.value.countsLowerBound || data.value.code !== undefined || ['ready', 'conflicts', 'applying', 'applied'].includes(data.value.state)),
	);
	const enabled = computed(
		() =>
			canResolve.value &&
			ready.value &&
			data.value?.state === 'ready' &&
			data.value.conflicts === '0' &&
			(!losses.value || consent.value) &&
			validReason(reason.value),
	);
	const states: Readonly<Record<string, string>> = {
		queued    : 'В очереди',
		prepare   : 'Подготовка',
		scanning  : 'Чтение списка объектов',
		verifying : 'Проверка копий',
		choosing  : 'Сравнение копий',
		conflicts : 'Требуется выбор копий',
		ready     : 'Готово к применению',
		applying  : 'Повторная проверка и применение',
		applied   : 'Каталог применён',
		failed    : 'Ошибка',
	};

	watch(
		() => data.value?.revision,
		() => {
			consent.value = false;

			if (cursors.value.length) cursors.value = [];
		},
	);

	function refreshReview() {
		refresh();
		refreshStatus();

		if (cursors.value.length) cursors.value = [];
		else refreshPage();
	}

	function previewCount(value: string) {
		return countsReady.value ? count(value, data.value?.countsLowerBound && value === '1000') : 'Не подсчитано';
	}

	async function apply() {
		if (!enabled.value || !revision.value) return;

		const body: Schemas['S3RecoveryApply'] = {
			previewRevision        : revision.value,
			confirmUnversionedLoss : losses.value && consent.value,
			reason                 : reason.value.trim(),
		};

		await submit(path + '/apply', body, revision.value);
	}
</script>

<template>
	<section class="panel panel-pad">
		<div class="toolbar">
			<h2>Предварительная проверка S3</h2>
			<button type="button" class="button" :disabled="loading || pageLoading" @click="refreshReview">Обновить</button>
		</div>
		<div class="toolbar">
			<RouterLink to="/recovery?tab=s3">К восстановлению из S3</RouterLink>
			<RouterLink :to="'/operations/' + id">Операция проверки</RouterLink>
		</div>
		<RecoveryQueryError v-if="error" :error="error" @retry="refreshReview" />
		<RecoveryQueryError v-if="statusError" :error="statusError" @retry="refreshStatus" />
		<p v-if="loading && !data" role="status">Загрузка результатов…</p>
		<dl v-if="data" class="field-grid">
			<div>
				<dt>UUID проверки</dt>
				<dd>
					<code>{{ id }}</code>
				</dd>
			</div>
			<div>
				<dt>Состояние</dt>
				<dd data-testid="recovery-s3-preview-state">{{ states[data.state] ?? label(data.state) }}</dd>
			</div>
			<div>
				<dt>Ревизия проверки</dt>
				<dd>
					<code>{{ data.revision }}</code>
				</dd>
			</div>
			<div>
				<dt>Копии-кандидаты</dt>
				<dd>{{ previewCount(data.candidates) }}</dd>
			</div>
			<div>
				<dt>Неразрешённые конфликты</dt>
				<dd>{{ previewCount(data.conflicts) }}</dd>
			</div>
			<div>
				<dt>Multipart без известного владельца</dt>
				<dd>{{ previewCount(data.unknownMultipart) }}</dd>
			</div>
			<div v-if="data.code">
				<dt>Код состояния</dt>
				<dd>
					<code>{{ data.code }}</code>
				</dd>
			</div>
		</dl>
		<p v-if="data?.state === 'failed'" class="muted">
			Проверьте причину в операции. Для новой проверки требуется пустой каталог и активный режим восстановления.
		</p>
	</section>
	<section v-if="listPath" class="panel panel-pad">
		<h2>Расхождения копий</h2>
		<RecoveryQueryError v-if="pageError" :error="pageError" @retry="refreshReview" />
		<p v-if="pageLoading && !page" role="status">Загрузка конфликтов…</p>
		<p v-if="page && !matchingPage && !pageLoading" class="muted" role="status">Ревизия расхождений изменилась. Обновите результаты перед решением.</p>
		<p v-if="matchingPage && !page?.items.length" class="empty-state">Расхождений, требующих внимания, нет.</p>
		<RecoveryS3Conflict
			v-for="item in page?.items ?? []"
			:key="item.bucketId + ':' + item.keyBase64"
			:conflict="item"
			:path="path"
			:revision="page?.revision"
			:editable="editable"
			:available="canResolve && !locked"
			@refresh="refreshReview"
		/>
		<nav v-if="cursors.length || page?.nextCursor" class="actions" aria-label="Страницы конфликтов">
			<button type="button" class="button" :disabled="!cursors.length || pageLoading" @click="cursors.pop()">Назад</button>
			<button
				type="button"
				class="button"
				:disabled="!matchingPage || !page?.nextCursor || pageLoading"
				@click="page?.nextCursor && cursors.push(page.nextCursor)"
			>
				Дальше
			</button>
		</nav>
	</section>
	<section v-if="editable && data && ['ready', 'conflicts'].includes(data.state)" class="panel panel-pad">
		<h2>Применение результата</h2>
		<p class="muted">Сервер повторно проверит выбранные копии перед публикацией каталога. Неизвестные multipart остаются в S3.</p>
		<p v-if="data.state === 'conflicts'" class="muted">Разрешите все конфликты перед применением.</p>
		<p v-if="reconstruction && reconstruction.state !== 'inert'" class="muted">Установка вышла из режима восстановления из S3.</p>
		<form @submit.prevent="apply">
			<RecoveryRevision :revision="revision" :current="data.revision" :loading="!canResolve || locked" @review="review" />
			<label v-if="losses" class="loss-confirmation">
				<input v-model="consent" type="checkbox" data-testid="recovery-s3-loss-confirm" :disabled="locked || !canResolve" required />
				Согласен потерять содержимое отличающихся неверсионируемых копий при выравнивании с выбранными данными.
			</label>
			<RecoveryReason v-model="reason" test-id="recovery-s3-apply-reason" label="Причина применения" :disabled="locked" />
			<RecoveryCommandError v-bind="notice" />
			<div class="actions">
				<button type="submit" class="button primary" data-testid="recovery-s3-apply" :disabled="locked || !enabled">
					{{ pending ? 'Отправляем…' : 'Применить каталог' }}
				</button>
			</div>
		</form>
	</section>
</template>

<style scoped>
	.loss-confirmation {
		display: block;
		margin-block: 0.75rem;
		padding: 0.65rem;
		color: var(--amber);
		background: var(--amber-wash);
		border-radius: var(--control-radius);
	}
</style>
