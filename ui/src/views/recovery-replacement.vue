<script setup lang="ts">
	import { computed, ref } from 'vue';
	import { RouterLink } from 'vue-router';

	import { useRecoveryAction, useRecoveryRevision } from './recovery-actions';
	import RecoveryCommandError from './recovery-command-error.vue';
	import { isRecoveryId, validPeerEndpoint, validReason } from './recovery-contract';
	import RecoveryReason from './recovery-reason.vue';
	import RecoveryRevision from './recovery-revision.vue';
	import type { components } from '../../generated/management';

	type Schemas = components['schemas'];

	const props                               = defineProps<{ site: Schemas['Site'] | null; sites: Schemas['Site'][]; localSiteId?: string; editable: boolean; blocked: boolean }>();
	const emit                                = defineEmits<{ refreshSite: [] }>();
	const { revision, ready, review }         = useRecoveryRevision(() => props.site?.revision);
	const { pending, locked, notice, submit } = useRecoveryAction(() => emit('refreshSite'));
	const replacementId                       = ref('');
	const name                                = ref('');
	const endpoint                            = ref('');
	const reason                              = ref('');
	const confirmed                           = ref(false);
	const id                                  = computed(() => replacementId.value.trim().toLowerCase());
	const known                               = computed(() => props.sites.some(({ id: siteId, name: label }) => siteId === id.value || label === name.value.trim()));
	const enabled = computed(
		() =>
			props.editable &&
			!props.blocked &&
			props.site &&
			!props.site.primary &&
			ready.value &&
			isRecoveryId(id.value) &&
			!known.value &&
			id.value !== props.site.id &&
			id.value !== props.localSiteId &&
			validPeerEndpoint(endpoint.value.trim()) &&
			Boolean(name.value.trim()) &&
			[...name.value.trim()].length <= 128 &&
			validReason(reason.value) &&
			confirmed.value,
	);

	async function register() {
		if (!enabled.value || !props.site || !revision.value) return;

		const body: Schemas['SiteReplacementRequest'] = {
			replacementSiteId      : id.value,
			name                   : name.value.trim(),
			peerEndpoint           : endpoint.value.trim(),
			externalFenceConfirmed : true,
			reason                 : reason.value.trim(),
		};

		await submit('/sites/' + props.site.id + '/replacement', body, revision.value);
	}
</script>

<template>
	<section class="panel panel-pad">
		<h2>Условия замены площадки</h2>
		<ol>
			<li>Остановите прежний runtime и исключите его доступ к S3, включая возможность поздних запросов.</li>
			<li>Перед заменой primary отдельно назначьте другую живую площадку основной.</li>
			<li>Зарегистрируйте новый UUID площадки и HTTPS-адрес peer.</li>
			<li>
				Доставьте согласованный roster, mTLS-сертификаты и keyring. Запустите <code>migrate --config &lt;путь&gt;</code> для добавления peers и
				последовательно перезапустите экземпляры.
			</li>
			<li>
				На пустой базе выполните <code>migrate</code>, затем <code>join-peer --config &lt;путь&gt; --donor-site &lt;UUID&gt;</code> до создания
				администратора и пользовательских настроек.
			</li>
			<li>
				Запустите <code>serve</code>. Ждите подтверждённый checkpoint и сверку S3. Ответ <code>PEER_JOIN_PENDING</code> означает, что S3 ещё закрыт.
			</li>
		</ol>
		<p v-if="site?.primary" class="error-text" role="status">
			Выбрана primary site. Сначала назначьте другую primary. <RouterLink to="/sites">Открыть площадки</RouterLink>
		</p>
		<form v-if="editable && site" @submit.prevent="register">
			<RecoveryRevision :revision="revision" :current="site.revision" :loading="blocked || locked" @review="review" />
			<div class="field-grid">
				<label class="field">
					UUID новой площадки
					<input v-model="replacementId" data-testid="recovery-replacement-id" autocomplete="off" :disabled="locked" required />
				</label>
				<label class="field">
					Имя новой площадки
					<input v-model="name" data-testid="recovery-replacement-name" :disabled="locked" required />
				</label>
				<label class="field">
					HTTPS-адрес peer (хост и порт)
					<input v-model="endpoint" data-testid="recovery-replacement-endpoint" type="url" :disabled="locked" required />
				</label>
				<RecoveryReason v-model="reason" test-id="recovery-replacement-reason" label="Причина замены" :disabled="locked" />
			</div>
			<p v-if="known" class="error-text" role="status">UUID или имя уже используются площадкой.</p>
			<p v-if="endpoint && !validPeerEndpoint(endpoint.trim())" class="error-text" role="status">Укажите HTTPS-адрес хоста с портом при необходимости.</p>
			<label>
				<input v-model="confirmed" data-testid="recovery-replacement-fence" type="checkbox" :disabled="locked" required />
				Подтверждаю внешнее отключение старого runtime и его доступа к S3.
			</label>
			<RecoveryCommandError v-bind="notice" />
			<div class="actions">
				<button type="submit" class="button primary" data-testid="recovery-replacement-submit" :disabled="locked || !enabled">
					{{ pending ? 'Отправляем…' : 'Зарегистрировать замену' }}
				</button>
			</div>
		</form>
	</section>
</template>
