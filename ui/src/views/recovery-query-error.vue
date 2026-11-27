<script setup lang="ts">
	import type { ApiError } from '../api/client';

	defineProps<{ error: ApiError }>();
	defineEmits<{ retry: [] }>();
</script>

<template>
	<div class="toolbar">
		<p class="error-text" role="alert">
			{{ error.message }} <span class="mono">({{ error.code }})</span>
		</p>
		<button type="button" class="button small" @click="$emit('retry')">Обновить данные</button>
	</div>
</template>
