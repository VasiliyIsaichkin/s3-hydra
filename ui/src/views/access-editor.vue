<script setup lang="ts">
	import { NButton, NModal } from 'naive-ui';
	import { computed, nextTick, onMounted, onScopeDispose, reactive, ref, shallowRef, watch } from 'vue';

	import { api, asApiError } from '../api/client';
	import { useCommand } from '../api/command';
	import { useQuery } from '../api/query';
	import { useSession } from '../api/session';
	import { accessDraft, accessHeading, prepareAccessWrite, type AccessWrite, type SensitiveDraft } from './access-actions';
	import AccessConflict from './access-conflict.vue';
	import AccessFields from './access-fields.vue';
	import { keyCreationSecret, type AccessAction, type AccessItem, type AccessOutcome, type AccessSchema, type AccessSecret } from './access-model';
	import AccessResult from './access-result.vue';

	type ResponseData = AccessItem | AccessSchema['KeyCreated' | 'Operation'] | AccessSecret | null;
	type MutationResult = { data: ResponseData; status: number; location: string | null };

	const props                              = defineProps<{ action: AccessAction }>();
	const emit                               = defineEmits<{ close: []; follow: [action: AccessAction] }>();
	const action                             = props.action;
	const original                           = accessDraft(action);
	const draft                              = reactive({ ...original });
	const sensitive                          = reactive<SensitiveDraft>({ password: '', accessKeyId: '', secretAccessKey: '', reason: '' });
	const item                               = 'item' in action ? action.item : null;
	const revision                           = ref(item?.revision ?? '');
	const latest                             = shallowRef<AccessItem | null>(null);
	const outcome                            = shallowRef<AccessOutcome | null>(null);
	const { state }                          = useSession();
	const command                            = useCommand();
	const { busy, canRetry, error, pending } = command;
	const formError                          = ref('');
	const copied                             = ref('');
	const conflictLoading                    = ref(false);
	const stale                              = ref(false);
	const uncertain                          = ref(false);
	const root                               = ref<HTMLElement>();
	const previousFocus                      = document.activeElement instanceof HTMLElement ? document.activeElement : null;
	const lifetime                           = new AbortController();

	let timer: ReturnType<typeof setTimeout> | undefined;
	let deadline = 0;
	let cycle    = 0;
	let closing  = false;

	const writesSensitiveInput =
		action.type === 'reveal' ||
		action.type === 'password' ||
		action.type === 'rotate' ||
		(action.type === 'create' && (action.kind === 'users' || action.kind === 'credentials'));
	const heading = computed(() => {
		if (outcome.value?.type === 'secret') return action.type === 'reveal' ? 'Ключ раскрыт' : 'Новый S3-ключ';
		if (outcome.value?.type === 'replay') return 'Ключ уже выпущен';
		if (outcome.value?.type === 'operation') return 'Изменения приняты';
		return accessHeading(action);
	});
	const submitLabel = computed(() => {
		if (action.type === 'edit') return 'Сохранить';
		if (action.type === 'reveal') return 'Раскрыть';
		if (action.type === 'remove') return action.kind === 'keys' ? 'Отозвать' : 'Удалить';
		if (action.type === 'rotate') return 'Заменить пару';
		if (action.type === 'password') return 'Сбросить пароль';
		if (action.kind === 'keys') return 'Выпустить ключ';
		return action.kind === 'credentials' ? 'Импортировать' : 'Создать';
	});

	const isAuthorized = () => state.verified && state.session?.user.role === 'full_access';
	const monitoredPath = computed(() => {
		if (!isAuthorized()) return null;

		const visible = outcome.value;

		if (visible?.type === 'secret') return 'keyId' in visible.pair ? `/keys/${visible.pair.keyId}` : `/credentials/${visible.pair.credentialId}`;
		return action.type === 'reveal' ? `/${action.kind}/${action.item.id}` : null;
	});
	const monitored = useQuery<AccessSchema['Key' | 'Credential']>(monitoredPath, [action.kind === 'keys' ? 'key' : 'credential']);

	function clearSensitive() {
		for (const field of root.value?.querySelectorAll<HTMLElement>('[data-access-sensitive]') ?? []) {
			if (field instanceof HTMLInputElement || field instanceof HTMLTextAreaElement) field.value = '';
			else field.textContent = '';
		}

		sensitive.password        = '';
		sensitive.accessKeyId     = '';
		sensitive.secretAccessKey = '';
		sensitive.reason          = '';
		copied.value              = '';

		clearTimeout(timer);
		timer    = undefined;
		deadline = 0;

		if (outcome.value?.type === 'secret') outcome.value = null;
	}

	function close() {
		if (closing) return;
		closing = true;
		cycle++;
		lifetime.abort();
		clearSensitive();
		command.discard();
		emit('close');

		void nextTick(() => {
			if (previousFocus?.isConnected) previousFocus.focus({ preventScroll: true });
		});
	}

	function follow(next: AccessAction) {
		closing = true;
		cycle++;
		lifetime.abort();
		clearSensitive();
		command.discard();
		emit('follow', next);
	}

	function startLifetime() {
		if (timer) return;
		deadline = Date.now() + 60_000;
		timer    = setTimeout(purgeSensitive, 60_000);
	}

	function expireSensitive() {
		if (deadline && Date.now() >= deadline) purgeSensitive();
	}

	function purgeSensitive() {
		if (outcome.value?.type === 'secret' || busy.value) close();
		else clearSensitive();
	}

	watch(
		() => [sensitive.password, sensitive.accessKeyId, sensitive.secretAccessKey, sensitive.reason],
		(values) => {
			if (values.some(Boolean)) startLifetime();
		},
		{ flush: 'sync' },
	);

	watch(() => state.generation, close, { flush: 'sync' });

	watch(
		isAuthorized,
		(authorized) => {
			if (authorized) return;
			if (writesSensitiveInput || outcome.value?.type === 'secret') close();
			else clearSensitive();
		},
		{ flush: 'sync' },
	);

	watch(
		[monitored.data, monitored.error],
		([metadata, failure]) => {
			const visible     = outcome.value;
			const expected    = visible?.type === 'secret' ? visible.revision : revision.value;
			const changed     = metadata && (metadata.revision !== expected || ('state' in metadata && metadata.state === 'revoked'));
			const unavailable = failure && [401, 403, 404].includes(failure.status);

			if ((!changed && !unavailable) || (visible?.type !== 'secret' && !(busy.value && action.type === 'reveal'))) return;
			cycle++;
			clearSensitive();
			uncertain.value = true;
			formError.value = 'Запись изменилась. Откройте действие заново по актуальным данным.';
		},
		{ flush: 'sync' },
	);

	onMounted(() => {
		window.addEventListener('pagehide', close);
		document.addEventListener('visibilitychange', expireSensitive);
	});

	onScopeDispose(() => {
		closing = true;
		cycle++;
		lifetime.abort();
		clearSensitive();
		window.removeEventListener('pagehide', close);
		document.removeEventListener('visibilitychange', expireSensitive);
	});

	function displayError() {
		const failure = error.value;

		if (!failure) return '';
		if (failure.code === 'LastAdministratorRequired') return 'Нужно оставить хотя бы одного активного пользователя с полным доступом.';
		if (failure.code === 'KeyIdConflict') return 'Этот Access Key ID уже используется.';
		if (failure.status === 409 && failure.code === 'InvalidRequest' && action.kind === 'users') return 'Этот логин уже используется.';
		if (failure.code === 'ResourceBusy' && action.kind === 'credentials') return 'Профиль используется источником или активной операцией.';
		return failure.details?.[0]?.reason ?? failure.message;
	}

	async function refreshRevision() {
		if (!item || conflictLoading.value) return;
		conflictLoading.value = true;

		try {
			latest.value = await api.get<AccessItem>(`/${action.kind}/${item.id}`, lifetime.signal);
		} catch (failure) {
			if (!closing) formError.value = asApiError(failure).message;
		} finally {
			conflictLoading.value = false;
		}
	}

	function adoptRevision() {
		if (!latest.value) return;
		revision.value  = latest.value.revision;
		stale.value     = false;
		formError.value = '';

		command.discard();
	}

	function showSecret(pair: AccessSecret, resultRevision: string) {
		clearSensitive();
		outcome.value = { type: 'secret', pair, revision: resultRevision };

		startLifetime();
		void nextTick(() => root.value?.querySelector<HTMLElement>('#access-dialog-title')?.focus());
	}

	function complete(result: MutationResult) {
		const data = result.data;

		if (action.kind === 'keys' && (action.type === 'create' || action.type === 'replace') && data) {
			if ('sensitive' in data) {
				const pair = keyCreationSecret(result.status, data);

				if (pair) {
					showSecret(pair, data.key.revision);

					return;
				}
			}

			if (result.status === 200 && 'accessKeyId' in data && 'principalId' in data) {
				outcome.value = { type: 'replay', key: data };

				return;
			}
		}

		if (action.type === 'reveal' && data && 'secretAccessKey' in data) {
			const responseId = 'keyId' in data ? data.keyId : data.credentialId;

			if (responseId === action.item.id && (!monitored.data.value || monitored.data.value.revision === revision.value)) {
				showSecret(data, revision.value);

				return;
			}
		}

		if (result.status === 202) {
			clearSensitive();
			outcome.value = { type: 'operation', path: result.location };

			return;
		}

		close();
	}

	async function send(spec?: AccessWrite) {
		if (closing || !isAuthorized()) return;

		const sentCycle = cycle;
		const result    = spec ? await command.run<ResponseData>(spec, writesSensitiveInput) : await command.retry<ResponseData>();

		if (closing || sentCycle !== cycle || !isAuthorized()) return;
		if (result) {
			complete(result);

			return;
		}

		if (error.value?.status === 412) {
			stale.value = true;

			await refreshRevision();
		} else if (error.value && (error.value.status === 0 || error.value.status >= 500) && !pending.value) {
			clearSensitive();
			uncertain.value = true;
		}
	}

	async function submit() {
		expireSensitive();

		if (busy.value || pending.value || stale.value || uncertain.value) return;
		formError.value = '';

		let spec: AccessWrite;

		try {
			spec = prepareAccessWrite(action, draft, original, sensitive, revision.value);
		} catch (failure) {
			if (failure instanceof Error) formError.value = failure.message;
			return;
		}

		await send(spec);
	}

	async function copy(part: 'accessKeyId' | 'secretAccessKey') {
		expireSensitive();

		const visible = outcome.value;

		if (!isAuthorized() || visible?.type !== 'secret') return;
		try {
			await navigator.clipboard.writeText(visible.pair[part]);

			if (outcome.value === visible) copied.value = 'Скопировано.';
		} catch {
			if (outcome.value === visible) copied.value = 'Буфер обмена недоступен. Выделите значение и скопируйте его вручную.';
		}
	}
</script>

<template>
	<NModal :show="isAuthorized()" :mask-closable="false" @esc="close" @close="close">
		<div ref="root" class="panel access-dialog" role="dialog" aria-modal="true" aria-labelledby="access-dialog-title">
			<h2 id="access-dialog-title" tabindex="-1">{{ heading }}</h2>
			<AccessResult
				v-if="outcome"
				:outcome="outcome"
				:replacement="action.type === 'replace' ? action.item : null"
				:copied="copied"
				@copy="copy"
				@close="close"
				@follow="follow"
			/>
			<form v-else class="access-stack" autocomplete="off" @submit.prevent="submit">
				<p v-if="item" class="muted access-break">
					{{ 'displayName' in item ? item.displayName : item.name }} <span class="mono">{{ item.id }}</span>
				</p>
				<p v-if="action.type === 'remove'">
					<template v-if="action.kind === 'keys'">Ключ потеряет доступ на этой площадке. Изолированные площадки получат отзыв после обмена.</template>
					<template v-else-if="action.kind === 'principals'">Связанные ключи и профили потеряют клиентский доступ на этой площадке.</template>
					<template v-else>Будет удалён профиль в s3-hydra. Действующую пару у провайдера можно отозвать отдельно.</template>
				</p>
				<p v-if="action.type === 'password'">Сброс пароля завершит действующие сеансы этого пользователя.</p>
				<p v-if="action.type === 'rotate'">После замены пары s3-hydra повторно проверит связанные источники.</p>
				<p v-if="action.type === 'reveal'">Раскрытие ключа будет зафиксировано в аудите. Укажите причину без паролей и ключей.</p>
				<p v-if="action.type === 'replace'">Переключите клиента на новую пару и затем отзовите прежний ключ.</p>
				<AccessFields :action="action" :disabled="busy || !!pending || stale || uncertain" :draft="draft" :sensitive="sensitive" />
				<AccessConflict
					v-if="stale"
					:revision="revision"
					:latest="latest"
					:loading="conflictLoading"
					@adopt="adoptRevision"
					@refresh="refreshRevision"
				/>
				<p v-if="formError || (error && !stale)" class="error-text" role="alert" data-testid="access-error">
					{{ formError || displayError() }} <code v-if="error && !formError">{{ error.code }}</code>
				</p>
				<p v-if="uncertain" class="muted" role="status">Проверьте актуальное состояние записи перед новой командой.</p>
				<p v-if="pending" class="muted">Результат запроса неизвестен. Можно повторить ту же команду на исходной площадке.</p>
				<div class="actions">
					<NButton v-if="pending" type="primary" :disabled="!canRetry" :loading="busy" data-testid="access-retry" @click="send()"
						>Повторить тот же запрос</NButton
					>
					<NButton
						v-else
						:type="action.type === 'remove' ? 'error' : 'primary'"
						attr-type="submit"
						:loading="busy"
						:disabled="stale || uncertain"
						data-testid="access-submit"
						>{{ submitLabel }}</NButton
					>
					<NButton data-testid="access-close" @click="close">{{ uncertain ? 'Закрыть' : 'Отмена' }}</NButton>
				</div>
			</form>
		</div>
	</NModal>
</template>
