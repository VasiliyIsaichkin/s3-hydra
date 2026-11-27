<script setup lang="ts">
	import { ArrowLeft, Plus } from '@lucide/vue';
	import { computed, reactive, ref, watch } from 'vue';
	import { useRoute, useRouter } from 'vue-router';

	import { useCommand } from '../api/command';
	import { usePagination } from '../api/pagination';
	import { useQuery } from '../api/query';
	import { useSession } from '../api/session';
	import CommandNotice from '../components/CommandNotice.vue';
	import Pagination from '../components/Pagination.vue';
	import QueryState from '../components/QueryState.vue';
	import StatusBadge from '../components/StatusBadge.vue';
	import { count, time } from '../presentation';
	import type { components } from '../../generated/management';

	type Schema = components['schemas'];

	const route     = useRoute();
	const router    = useRouter();
	const { state } = useSession();
	const full      = computed(() => state.verified && state.session?.user.role === 'full_access');
	const id        = computed(() => (typeof route.params.id === 'string' ? route.params.id : ''));
	const pager     = usePagination('/sources');
	const base      = computed(() => (id.value ? '/sources/' + encodeURIComponent(id.value) : null));
	const list = useQuery<Schema['SourcePage']>(
		computed(() => (id.value ? null : pager.path.value)),
		['source', 'capability'],
	);
	const record = useQuery<Schema['Source']>(base, ['source', 'capability', 'operation', 'status']);
	const caps = useQuery<Schema['SourceCapabilities']>(
		computed(() => (base.value ? base.value + '/capabilities' : null)),
		['source', 'capability', 'operation'],
	);
	const source = record.data;
	const form   = ref<'create' | 'edit' | 'diagnostics' | null>(null);
	const profiles = useQuery<Schema['CredentialPage']>(
		computed(() => (form.value && form.value !== 'diagnostics' && full.value ? '/credentials?pageSize=100' : null)),
		['credential'],
	);
	const command  = useCommand();
	const revision = ref<string>();
	const original = ref<Schema['Source']>();
	const changed  = computed(() => !!revision.value && !!source.value && source.value.revision !== revision.value);
	const draft = reactive<Schema['SourceCreate']>({
		name            : '',
		endpoint        : '',
		region          : '',
		bucketName      : '',
		addressingStyle : 'path',
		verifyTls       : true,
		credentialId    : '',
	});
	const evidence = computed(() => caps.data.value?.evidence ?? []);
	const capGroup = ref('');
	const visible  = computed(() => (capGroup.value ? evidence.value.filter((row) => row.state === capGroup.value) : evidence.value));

	function begin(mode: 'create' | 'edit' | 'diagnostics') {
		const row = source.value;
		original.value = row ?? undefined;

		Object.assign(draft, {
			name            : row?.name ?? '',
			endpoint        : row?.endpoint ?? '',
			region          : row?.region ?? '',
			bucketName      : row?.bucketName ?? '',
			addressingStyle : row?.addressingStyle ?? 'path',
			credentialId    : '',
		});

		form.value     = mode;
		revision.value = mode === 'create' ? undefined : row?.revision;

		command.discard();
	}

	async function save(retry = false) {
		const mode = form.value;

		if (!mode) return;

		const { credentialId, ...connection } = draft;
		const baseline                        = original.value;
		const edits: Schema['SourcePatch']    = {};

		if (mode === 'edit' && baseline) {
			if (connection.name !== baseline.name) edits.name = connection.name;
			if (connection.endpoint !== baseline.endpoint) edits.endpoint = connection.endpoint;
			if (connection.bucketName !== baseline.bucketName) edits.bucketName = connection.bucketName;
			if (connection.region !== baseline.region) edits.region = connection.region;
			if (connection.addressingStyle !== baseline.addressingStyle) edits.addressingStyle = connection.addressingStyle;
			if (credentialId) edits.credentialId = credentialId;
			if (!retry && !Object.keys(edits).length) {
				form.value = null;

				return;
			}
		}

		const body = mode === 'diagnostics' ? undefined : mode === 'create' ? { ...connection, credentialId } : edits;

		const result = retry
			? await command.retry()
			: await command.run({
					method   : mode === 'edit' ? 'PATCH' : 'POST',
					path     : mode === 'create' ? '/sources' : base.value + (mode === 'diagnostics' ? '/diagnostics' : ''),
					revision : revision.value,
					body,
				});

		if (result) {
			form.value = null;

			if (result.location) await router.push(result.location);
		}
	}

	watch([id, () => state.generation], () => {
		form.value = null;

		command.discard();
	});
</script>

<template>
	<section class="page" aria-labelledby="view-title">
		<header class="page-head">
			<div>
				<RouterLink v-if="id" class="crumb" to="/sources"><ArrowLeft :size="15" aria-hidden="true" /> Источники</RouterLink>
				<h1 id="view-title">{{ id ? (source?.name ?? 'Источник') : 'Источники' }}</h1>
				<p v-if="source">
					<code>{{ source.bucketName }}</code>
				</p>
			</div>
			<button v-if="!id && full" class="button primary" type="button" data-testid="source-add" @click="begin('create')">
				<Plus :size="17" aria-hidden="true" /> Подключить источник
			</button>
			<StatusBadge v-if="source" :state="source.state" />
		</header>
		<section v-if="form && full" class="panel">
			<header class="panel-head">
				<h2>{{ form === 'diagnostics' ? 'Повторная диагностика' : form === 'create' ? 'Новый источник' : 'Изменить подключение' }}</h2>
			</header>
			<form class="panel-section" @submit.prevent="save()">
				<p v-if="form === 'diagnostics'">Диагностика проверит API источника и удалит свои пробные данные. Итог и очистка появятся в операции.</p>
				<div v-else class="field-grid">
					<label class="field">Имя<input v-model.trim="draft.name" required maxlength="120" data-testid="source-name" /></label>
					<label class="field"
						>HTTPS endpoint<input
							v-model.trim="draft.endpoint"
							type="url"
							required
							placeholder="https://s3.example.net"
							data-testid="source-endpoint"
					/></label>
					<label class="field">Физический бакет<input v-model.trim="draft.bucketName" required data-testid="source-bucket" /></label>
					<label class="field">Регион<input v-model.trim="draft.region" required data-testid="source-region" /></label>
					<label class="field"
						>Стиль адресации<select v-model="draft.addressingStyle" data-testid="source-addressing">
							<option value="path">Бакет в пути</option>
							<option value="virtual_hosted">Бакет в имени хоста</option>
						</select></label
					>
					<label class="field"
						>Профиль доступа<select v-model="draft.credentialId" :required="form === 'create'" data-testid="source-credential">
							<option value="">{{ form === 'edit' ? 'Оставить текущий профиль' : 'Выберите профиль' }}</option>
							<option v-for="row in profiles.data.value?.items" :key="row.id" :value="row.id">{{ row.name }}</option></select
						><small v-if="profiles.error.value">{{ profiles.error.value.message }}</small
						><RouterLink to="/access/credentials">Профили доступа</RouterLink></label
					>
				</div>
				<div v-if="changed" class="state-panel">
					<span>Текущее подключение: {{ source?.endpoint }}, {{ source?.bucketName }}, {{ source?.region }}</span
					><button
						type="button"
						class="button"
						@click="
							revision = source?.revision;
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
					@reload="record.refresh()"
					@retry="save(true)"
					@discard="
						command.discard();
						record.refresh();
					"
				/>
				<div class="actions">
					<button type="submit" class="button primary" :disabled="command.busy.value || !!command.pending.value" data-testid="source-submit">
						{{ form === 'diagnostics' ? 'Запустить диагностику' : 'Сохранить подключение' }}</button
					><button type="button" class="button" @click="form = null">Закрыть</button>
				</div>
			</form>
		</section>
		<section v-if="!id" class="panel">
			<QueryState
				:loading="list.loading.value"
				:error="list.error.value"
				:empty="!list.data.value?.items.length"
				text="Подключите существующий физический бакет, чтобы использовать его для хранения."
				@retry="list.error.value?.code === 'PageCursorExpired' ? pager.page(null) : list.refresh()"
			/>
			<div v-if="list.data.value?.items.length" class="scroll-table" role="region" aria-label="Список источников" tabindex="0">
				<table class="record-table">
					<thead>
						<tr>
							<th scope="col">Источник</th>
							<th scope="col">Физический бакет</th>
							<th scope="col">Состояние</th>
							<th scope="col">Отправка</th>
						</tr>
					</thead>
					<tbody>
						<tr v-for="row in list.data.value.items" :key="row.id">
							<td>
								<RouterLink :to="'/sources/' + row.id">{{ row.name }}</RouterLink
								><small>{{ row.region }}</small>
							</td>
							<td>
								<code>{{ row.bucketName }}</code>
							</td>
							<td><StatusBadge :state="row.state" /></td>
							<td><StatusBadge :state="row.backpressure?.mode ?? 'unknown'" /></td>
						</tr>
					</tbody>
				</table>
			</div>
			<Pagination :next="list.data.value?.nextCursor" :started="!!pager.cursor.value" :size="list.data.value?.items.length ?? 0" @page="pager.page" />
		</section>
		<template v-else>
			<QueryState :loading="record.loading.value" :error="record.error.value" :empty="!source" @retry="record.refresh()" />
			<template v-if="source">
				<div class="pane-grid">
					<section class="panel">
						<header class="panel-head">
							<h2>Подключение</h2>
							<StatusBadge :state="source.applyState" />
						</header>
						<div class="panel-section">
							<dl class="detail-grid">
								<div>
									<dt>Желаемый endpoint</dt>
									<dd>
										<code>{{ source.endpoint }}</code>
									</dd>
								</div>
								<div>
									<dt>Применённый endpoint</dt>
									<dd>
										<code>{{ source.appliedConnection?.endpoint ?? 'Не подтверждён' }}</code>
									</dd>
								</div>
								<div>
									<dt>Желаемый бакет и регион</dt>
									<dd>{{ source.bucketName }}, {{ source.region }}</dd>
								</div>
								<div>
									<dt>Применённый бакет и регион</dt>
									<dd>
										{{
											source.appliedConnection
												? source.appliedConnection.bucketName + ', ' + source.appliedConnection.region
												: 'Не подтверждены'
										}}
									</dd>
								</div>
							</dl>
							<p v-if="source.reason" class="state-panel">{{ source.reason }}</p>
							<div v-if="full" class="actions">
								<button class="button" type="button" @click="begin('edit')">Изменить подключение</button
								><button class="button" type="button" data-testid="source-diagnostics" @click="begin('diagnostics')">
									Повторить диагностику
								</button>
							</div>
						</div>
					</section>
					<section class="panel">
						<header class="panel-head">
							<h2>Состояние источника</h2>
							<StatusBadge :state="source.backpressure?.mode ?? 'unknown'" />
						</header>
						<div class="panel-section">
							<dl class="detail-grid">
								<div>
									<dt>Доступность</dt>
									<dd><StatusBadge :state="source.health.state" /></dd>
								</div>
								<div>
									<dt>Последнее наблюдение</dt>
									<dd>{{ time(source.health.checkedAt) }}</dd>
								</div>
								<div v-if="source.backpressure?.lastErrorCode">
									<dt>Код S3</dt>
									<dd>
										<code>{{ source.backpressure.lastErrorCode }}</code>
									</dd>
								</div>
								<div v-if="source.backpressure?.retryNotBefore">
									<dt>Попытка не раньше</dt>
									<dd>{{ time(source.backpressure.retryNotBefore) }}</dd>
								</div>
								<div v-if="source.backpressure?.maxParallelHeadersPerInstance != null">
									<dt>Лимит на экземпляр</dt>
									<dd>{{ source.backpressure.maxParallelHeadersPerInstance }}</dd>
								</div>
								<div v-if="source.backpressure?.mode === 'recovering'">
									<dt>Успешных проверок восстановления</dt>
									<dd>{{ source.backpressure.recoverySuccesses }}</dd>
								</div>
							</dl>
							<p v-if="source.health.reason" class="muted">{{ source.health.reason }}</p>
						</div>
					</section>
				</div>
				<section class="panel">
					<header class="panel-head">
						<div>
							<h2>Возможности</h2>
							<p>Проверки операций для текущего подключения.</p>
						</div>
						<StatusBadge
							v-if="caps.data.value"
							:state="caps.data.value.cleanup.state"
							:text="
								'Очистка: ' +
								{ not_needed: 'не требуется', complete: 'подтверждена', pending: 'ожидает', running: 'в работе', blocked: 'заблокирована' }[
									caps.data.value.cleanup.state
								]
							"
						/>
					</header>
					<div v-if="caps.data.value && caps.data.value.sourceRevision !== source.revision" class="inline-notice">
						Свидетельства относятся к предыдущей ревизии источника.
					</div>
					<div v-if="caps.data.value?.cleanup.reason" class="panel-pad muted">
						{{ caps.data.value.cleanup.reason }}. Осталось объектов: {{ count(caps.data.value.cleanup.remainingObjects) }}.
					</div>
					<div v-if="evidence.length" class="panel-pad toolbar">
						<label class="field"
							>Результат<select v-model="capGroup">
								<option value="">Все результаты</option>
								<option value="supported">Подтверждено</option>
								<option value="unsupported">Не поддерживается</option>
								<option value="forbidden">Нет прав</option>
								<option value="unknown">Не проверено</option>
							</select></label
						>
					</div>
					<QueryState
						:loading="caps.loading.value"
						:error="caps.error.value"
						:empty="!visible.length"
						text="Для выбранного результата нет доказательств."
						@retry="caps.refresh()"
					/>
					<div v-if="visible.length" class="scroll-table" role="region" aria-label="Перечень возможностей" tabindex="0">
						<table class="record-table">
							<thead>
								<tr>
									<th scope="col">Операция</th>
									<th scope="col">Результат</th>
									<th scope="col">Доказательство</th>
									<th scope="col">Наблюдение</th>
								</tr>
							</thead>
							<tbody>
								<tr v-for="row in visible" :key="row.capability + row.operation">
									<td>
										<code>{{ row.operation }}</code
										><small>{{ row.capability }}</small>
									</td>
									<td><StatusBadge :state="row.state" /></td>
									<td>
										{{ row.reason
										}}<small
											><code>{{ row.evidenceLevel }}</code></small
										>
									</td>
									<td>{{ time(row.observedAt) }}</td>
								</tr>
							</tbody>
						</table>
					</div>
				</section>
			</template>
		</template>
	</section>
</template>
