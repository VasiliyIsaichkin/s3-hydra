<script setup lang="ts">
	import { ref } from 'vue';
	import { useRouter } from 'vue-router';

	import { useQuery } from '../api/query';
	import { isRecoveryId } from './recovery-contract';
	import RecoveryQueryError from './recovery-query-error.vue';
	import RecoveryS3Create from './recovery-s3-create.vue';
	import type { components } from '../../generated/management';

	const props                             = defineProps<{ editable: boolean }>();
	const router                            = useRouter();
	const previewId                         = ref('');
	const { data, error, loading, refresh } = useQuery<components['schemas']['S3ReconstructionStatus']>('/recovery/s3', ['status', 'operation']);
	const labels = {
		inactive : 'Режим восстановления не активирован',
		inert    : 'Установка в режиме восстановления',
		applied  : 'Каталог применён',
	};

	function openPreview() {
		const id = previewId.value.trim().toLowerCase();

		if (isRecoveryId(id)) void router.push('/recovery/s3/' + id);
	}
</script>

<template>
	<section class="panel panel-pad">
		<h2>Восстановление новой установки из S3</h2>
		<RecoveryQueryError v-if="error" :error="error" @retry="refresh" />
		<p v-if="loading && !data" role="status">Загрузка состояния восстановления…</p>
		<dl v-if="data" class="field-grid">
			<div>
				<dt>Состояние</dt>
				<dd>{{ labels[data.state] }}</dd>
			</div>
			<div>
				<dt>Входящий S3-трафик и фоновые задачи</dt>
				<dd>{{ data.nativeWorkEnabled ? 'Разрешены режимом восстановления' : 'Приостановлены для восстановления' }}</dd>
			</div>
		</dl>
		<details :open="data?.state === 'inactive' || undefined">
			<summary>Внешние условия восстановления</summary>
			<ol>
				<li>Исключите работу прежних процессов и подготовьте новые installation/site ID, пустую PG и внешний keyring.</li>
				<li>Выполните <code>migrate</code>, затем <code>recover-s3 --config &lt;путь&gt;</code> до запуска обычных рабочих процессов.</li>
				<li>Создайте нового администратора и настройте доступ к существующим физическим бакетам. Затем проверьте статус установки здесь.</li>
			</ol>
			<p class="muted">Из S3 доступны наблюдаемые копии и, если выбрано, нативные версии. Доступ и логические идентификаторы версий создаются заново.</p>
		</details>
	</section>
	<section class="panel panel-pad">
		<h2>Поиск предварительной проверки</h2>
		<form class="toolbar" @submit.prevent="openPreview">
			<label class="field">
				UUID предварительной проверки
				<input v-model="previewId" data-testid="recovery-s3-preview-id" spellcheck="false" autocomplete="off" required />
			</label>
			<button type="submit" class="button" data-testid="recovery-s3-preview-open" :disabled="!isRecoveryId(previewId.trim())">Открыть проверку</button>
		</form>
	</section>
	<RecoveryS3Create
		v-if="props.editable && data?.state === 'inert'"
		:revision="data.revision"
		:available="!data.nativeWorkEnabled && !loading && !error"
		@refresh="refresh"
	/>
</template>
