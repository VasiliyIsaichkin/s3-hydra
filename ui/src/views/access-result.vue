<script setup lang="ts">
	import { NButton } from 'naive-ui';
	import { RouterLink } from 'vue-router';

	import type { AccessAction, AccessOutcome, AccessSchema } from './access-model';

	defineProps<{ outcome: AccessOutcome; replacement: AccessSchema['Key'] | null; copied: string }>();

	const emit = defineEmits<{ close: []; follow: [action: AccessAction]; copy: [part: 'accessKeyId' | 'secretAccessKey'] }>();
</script>

<template>
	<section v-if="outcome.type === 'secret'" class="access-stack" data-testid="access-secret">
		<p>Ключ виден до закрытия окна, максимум 60 секунд.</p>
		<template v-if="'generation' in outcome.pair">
			<p class="muted">
				Поколение <span class="mono">{{ outcome.pair.generation }}</span>
			</p>
		</template>
		<div class="access-secret-field">
			<span>Access Key ID</span>
			<code class="access-break" data-access-sensitive>{{ outcome.pair.accessKeyId }}</code>
			<NButton size="small" @click="emit('copy', 'accessKeyId')">Копировать Access Key ID</NButton>
		</div>
		<div class="access-secret-field">
			<span>Secret Key</span>
			<code class="access-break" data-access-sensitive data-testid="access-secret-value">{{ outcome.pair.secretAccessKey }}</code>
			<NButton size="small" data-testid="access-copy-secret" @click="emit('copy', 'secretAccessKey')">Копировать Secret Key</NButton>
		</div>
		<p v-if="copied" role="status">{{ copied }}</p>
		<p v-if="replacement" class="muted">У новой пары срок изначально не задан. Отзовите прежний ключ после переключения клиента на новую пару.</p>
		<div class="actions">
			<NButton v-if="replacement" size="small" @click="emit('follow', { kind: 'keys', type: 'remove', item: replacement })"
				>К отзыву прежнего ключа</NButton
			>
			<NButton type="primary" data-testid="access-close-secret" @click="emit('close')">Закрыть</NButton>
		</div>
	</section>
	<section v-else-if="outcome.type === 'replay'" class="access-stack" data-testid="access-key-replay">
		<p>
			Сервер подтвердил ранее выпущенный ключ <strong>{{ outcome.key.name }}</strong
			>. Secret Key можно получить отдельным запросом с причиной.
		</p>
		<div class="actions">
			<NButton type="primary" @click="emit('follow', { kind: 'keys', type: 'reveal', item: outcome.key })">Указать причину раскрытия</NButton>
			<NButton @click="emit('close')">Закрыть</NButton>
		</div>
	</section>
	<section v-else-if="outcome.type === 'operation'" class="access-stack">
		<p>Ход проверки источников и применённое поколение указаны в операции.</p>
		<div class="actions">
			<RouterLink v-if="outcome.path" :to="outcome.path" data-testid="access-operation-link" @click="emit('close')">Открыть операцию</RouterLink>
			<span v-else class="muted">Сервер не вернул ссылку на операцию.</span>
			<NButton @click="emit('close')">Закрыть</NButton>
		</div>
	</section>
</template>
