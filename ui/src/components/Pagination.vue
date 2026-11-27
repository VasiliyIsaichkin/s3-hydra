<script setup lang="ts">
	import { ChevronRight } from '@lucide/vue';
	defineProps<{ next?: string | null; started?: boolean; size: number }>();
	defineEmits<{ page: [cursor: string | null] }>();
</script>

<template>
	<div v-if="next || started" class="list-foot">
		<button v-if="started" type="button" class="button small" @click="$emit('page', null)">К первой странице</button>
		<span class="muted">Строк на странице: {{ size }}</span>
		<button v-if="next" type="button" class="button small" @click="$emit('page', next)">Дальше <ChevronRight :size="16" aria-hidden="true" /></button>
	</div>
</template>
