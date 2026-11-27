<script setup lang="ts">
	import { TriangleAlert } from '@lucide/vue';

	import type { ApiError } from '../api/client';

	defineProps<{ loading: boolean; error: ApiError | null; empty?: boolean; text?: string }>();
	defineEmits<{ retry: [] }>();
</script>

<template>
	<div v-if="error" class="state-panel" role="status">
		<TriangleAlert :size="20" aria-hidden="true" />
		<div>
			<strong>{{ error.message }}</strong
			><span v-if="error.requestId" class="muted"
				>Запрос <code>{{ error.requestId }}</code></span
			>
		</div>
		<button type="button" class="button small" @click="$emit('retry')">Повторить загрузку</button>
	</div>
	<div v-else-if="loading && empty !== false" class="loading-lines" role="status" aria-label="Загрузка"><span></span><span></span><span></span></div>
	<div v-else-if="empty" class="empty-state">{{ text ?? 'Пока нет записей.' }}<slot name="empty" /></div>
	<slot v-if="!empty" />
</template>
