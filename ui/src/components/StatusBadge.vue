<script setup lang="ts">
	import { Check, Clock3, Minus, TriangleAlert, X } from '@lucide/vue';
	import { computed } from 'vue';

	import { label } from '../presentation';

	const props = defineProps<{ state: string; text?: string }>();
	const tone = computed(() => {
		if (['ready', 'healthy', 'succeeded', 'supported', 'complete', 'connected', 'applied', 'active'].includes(props.state)) return 'positive';
		if (['blocked', 'failed', 'unavailable', 'manual_rejoin_required', 'forbidden'].includes(props.state)) return 'negative';
		if (['degraded', 'limited', 'recovering', 'autonomous', 'partial'].includes(props.state)) return 'warning';
		if (['candidate', 'running', 'pending', 'initializing'].includes(props.state)) return 'progress';
		return 'neutral';
	});
	const icon = computed(() => ({ positive: Check, negative: X, warning: TriangleAlert, progress: Clock3, neutral: Minus })[tone.value]);
</script>

<template>
	<span class="status-badge" :data-tone="tone"><component :is="icon" :size="14" aria-hidden="true" />{{ text ?? label(state) }}</span>
</template>
