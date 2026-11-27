<script setup lang="ts">
	import { computed, ref } from 'vue';
	import { RouterLink } from 'vue-router';

	import { useQuery } from '../api/query';
	import { useRecoveryAction } from './recovery-actions';
	import RecoveryCommandError from './recovery-command-error.vue';
	import { validReason } from './recovery-contract';
	import RecoveryQueryError from './recovery-query-error.vue';
	import RecoveryReason from './recovery-reason.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props      = defineProps<{ id: string; editable: boolean }>();
	const cursor     = ref<string[]>([]);
	const base       = '/snapshots?pageSize=40';
	const listPath   = computed(() => (props.id ? null : base + (cursor.value.length ? '&cursor=' + encodeURIComponent(cursor.value.at(-1)!) : '')));
	const detailPath = computed(() => (props.id ? '/snapshots/' + props.id : null));
	const formPath   = (path: string) => computed(() => (!props.id && props.editable ? path : null));
	const {
		data: list,
		loading: listLoading,
		error: listError,
		refresh: refreshList,
	} = useQuery<Schemas['RecoverySnapshotPage']>(listPath, ['operation', 'status', 'site']);
	const {
		data: detail,
		loading: detailLoading,
		error: detailError,
		refresh: refreshDetail,
	} = useQuery<Schemas['RecoverySnapshot']>(detailPath, ['operation', 'status']);
	const { data: sites, error: sitesError, refresh: refreshSites }    = useQuery<Schemas['SitePage']>(formPath('/sites?pageSize=1000'), ['site']);
	const { data: status, error: statusError, refresh: refreshStatus } = useQuery<Schemas['Status']>(formPath('/status'), ['status', 'site']);
	const {
		data: reconstruction,
		error: reconstructionError,
		refresh: refreshReconstruction,
	} = useQuery<Schemas['S3ReconstructionStatus']>(formPath('/recovery/s3'), ['status', 'operation']);
	const { pending, locked, notice, submit } = useRecoveryAction();
	const reason                              = ref('');
	const recipient                           = ref('');
	const directions                          = { export: 'Экспорт', import: 'Импорт' };
	const states                              = { building: 'Подготовка', complete: 'Готов', retired: 'Выведен из использования', failed: 'Ошибка' };
	const candidates = computed(() =>
		status.value && sites.value ? sites.value.items.filter(({ id, mode }) => id !== status.value?.siteId && mode !== 'registered') : [],
	);
	const canSubmit = computed(
		() =>
			props.editable &&
			Boolean(reconstruction.value?.nativeWorkEnabled) &&
			!sitesError.value &&
			!statusError.value &&
			!reconstructionError.value &&
			candidates.value.some(({ id }) => id === recipient.value) &&
			validReason(reason.value),
	);

	function rereadList() {
		if (listError.value?.code === 'PageCursorExpired' && cursor.value.length) cursor.value = [];
		else refreshList();
	}

	async function exportSnapshot() {
		if (!canSubmit.value) return;

		const body: Schemas['RecoverySnapshotCreate'] = { recipientSiteId: recipient.value, reason: reason.value.trim() };

		await submit('/snapshots', body);
	}
</script>

<template>
	<section v-if="id" class="panel panel-pad">
		<h2>Состояние снимка</h2>
		<RouterLink to="/recovery?tab=snapshots">К списку снимков</RouterLink>
		<RecoveryQueryError v-if="detailError" :error="detailError" @retry="refreshDetail" />
		<p v-if="detailLoading && !detail" role="status">Загрузка снимка…</p>
		<dl v-if="detail" class="field-grid">
			<div>
				<dt>UUID снимка</dt>
				<dd>
					<code>{{ detail.id }}</code>
				</dd>
			</div>
			<div>
				<dt>Состояние</dt>
				<dd>{{ states[detail.state] }}</dd>
			</div>
			<div>
				<dt>Направление</dt>
				<dd>{{ directions[detail.direction] }}</dd>
			</div>
			<div>
				<dt>Площадка-источник</dt>
				<dd>
					<code>{{ detail.sourceSiteId }}</code>
				</dd>
			</div>
			<div>
				<dt>Получатель</dt>
				<dd>
					<code v-if="detail.recipientSiteId">{{ detail.recipientSiteId }}</code
					><span v-else>Не указан</span>
				</dd>
			</div>
			<div>
				<dt>Создан</dt>
				<dd>
					<time :datetime="detail.createdAt">{{ detail.createdAt }}</time>
				</dd>
			</div>
			<div>
				<dt>Эпоха журнала</dt>
				<dd>
					<code>{{ detail.journalEpoch }}</code>
				</dd>
			</div>
			<div>
				<dt>Граница журнала</dt>
				<dd>{{ detail.barrierSequence }}</dd>
			</div>
			<div>
				<dt>Хранится, байт</dt>
				<dd>{{ detail.retainedBytes }}</dd>
			</div>
			<div>
				<dt>Поколение источника</dt>
				<dd>{{ detail.sourceGeneration ?? 'Неизвестно' }}</dd>
			</div>
			<div>
				<dt>Ревизия</dt>
				<dd>
					<code>{{ detail.revision }}</code>
				</dd>
			</div>
			<div v-if="detail.code">
				<dt>Код состояния</dt>
				<dd>
					<code>{{ detail.code }}</code>
				</dd>
			</div>
		</dl>
	</section>
	<template v-else>
		<section class="panel panel-pad">
			<div class="toolbar">
				<h2>Снимки</h2>
				<button type="button" class="button" :disabled="listLoading" @click="rereadList">Обновить</button>
			</div>
			<RecoveryQueryError v-if="listError" :error="listError" @retry="rereadList" />
			<p v-if="listLoading && !list" role="status">Загрузка снимков…</p>
			<p v-if="list && !list.items.length" class="empty-state">Снимков нет.</p>
			<div v-if="list?.items.length" class="scroll-table">
				<table class="record-table">
					<thead>
						<tr>
							<th scope="col">Снимок</th>
							<th scope="col">Направление</th>
							<th scope="col">Состояние</th>
							<th scope="col">Хранится, байт</th>
						</tr>
					</thead>
					<tbody>
						<tr v-for="item in list.items" :key="item.id">
							<td>
								<RouterLink :to="'/recovery/snapshots/' + item.id">{{ item.id }}</RouterLink>
							</td>
							<td>{{ directions[item.direction] }}</td>
							<td>
								{{ states[item.state] }} <code v-if="item.code">{{ item.code }}</code>
							</td>
							<td>{{ item.retainedBytes }}</td>
						</tr>
					</tbody>
				</table>
			</div>
			<nav v-if="cursor.length || list?.nextCursor" class="actions" aria-label="Страницы снимков">
				<button type="button" class="button" :disabled="!cursor.length || listLoading" @click="cursor.pop()">Назад</button>
				<button type="button" class="button" :disabled="!list?.nextCursor || listLoading" @click="list?.nextCursor && cursor.push(list.nextCursor)">
					Дальше
				</button>
			</nav>
		</section>
		<section v-if="editable" class="panel panel-pad">
			<h2>Экспорт снимка</h2>
			<p class="muted">Снимок переносит метаданные по mTLS. Данные объектов читаются из S3 при сверке.</p>
			<RecoveryQueryError v-if="sitesError" :error="sitesError" @retry="refreshSites" />
			<RecoveryQueryError v-if="statusError" :error="statusError" @retry="refreshStatus" />
			<RecoveryQueryError v-if="reconstructionError" :error="reconstructionError" @retry="refreshReconstruction" />
			<p v-if="sites && status && !candidates.length" class="empty-state">Нет другой активной площадки в roster.</p>
			<p v-if="reconstruction?.state === 'inert'" class="muted">Экспорт недоступен, пока установка восстанавливается из S3.</p>
			<form @submit.prevent="exportSnapshot">
				<div class="field-grid">
					<label class="field">
						Площадка-получатель
						<select v-model="recipient" data-testid="recovery-snapshot-recipient" :disabled="locked" required>
							<option value="" disabled>Выберите получателя</option>
							<option v-for="site in candidates" :key="site.id" :value="site.id">{{ site.name }}</option>
						</select>
					</label>
					<RecoveryReason v-model="reason" test-id="recovery-snapshot-reason" label="Причина экспорта" :disabled="locked" />
				</div>
				<RecoveryCommandError v-bind="notice" />
				<div class="actions">
					<button type="submit" class="button primary" data-testid="recovery-snapshot-submit" :disabled="locked || !canSubmit">
						{{ pending ? 'Отправляем…' : 'Создать снимок' }}
					</button>
				</div>
			</form>
		</section>
	</template>
</template>
