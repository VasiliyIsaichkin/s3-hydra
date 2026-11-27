<script setup lang="ts">
	defineProps<{ revision?: string; current?: string; loading?: boolean }>();
	defineEmits<{ review: [] }>();
</script>

<template>
	<p v-if="revision" class="muted">
		Исходная ревизия <code>{{ revision }}</code>
	</p>
	<div v-if="current && revision && current !== revision" class="toolbar" data-testid="recovery-revision-changed">
		<p class="error-text" role="status">
			Данные изменились. Актуальная ревизия <code>{{ current }}</code
			>.
		</p>
		<button type="button" class="button small" :disabled="loading" @click="$emit('review')">Проверил актуальную ревизию</button>
	</div>
</template>
