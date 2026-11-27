<script setup lang="ts">
	import type { ApiError } from '../api/client';

	defineProps<{ error: ApiError | null; uncertain: boolean; canRetry: boolean; retry: () => void; discard: () => void }>();
</script>

<template>
	<p v-if="error" class="error-text" role="alert">
		{{ error.message }} <span class="mono">({{ error.code }})</span>
		<template v-if="error.retryAfter"> Повтор доступен после {{ error.retryAfter }}.</template>
	</p>
	<div v-if="uncertain">
		<p class="muted">Результат команды неизвестен. Сначала проверьте операции или повторите тот же запрос на исходной площадке.</p>
		<div class="actions">
			<button type="button" class="button small" :disabled="!canRetry" @click="retry">Повторить тот же запрос</button>
			<button type="button" class="button small" @click="discard">Разблокировать черновик</button>
		</div>
	</div>
</template>
