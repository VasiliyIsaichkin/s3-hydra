<script setup lang="ts">
	import { useId } from 'vue';

	import { validReason } from './recovery-contract';

	const reason = defineModel<string>({ required: true });

	defineProps<{ label: string; testId: string; disabled?: boolean; utf8?: boolean }>();

	const description = useId();
</script>

<template>
	<label class="field">
		{{ label }}
		<textarea v-model="reason" :data-testid="testId" :disabled="disabled" :aria-describedby="description" rows="2" required />
		<span :id="description" class="muted">
			<template v-if="reason && !validReason(reason, utf8)">Введите причину до 1024 {{ utf8 ? 'байт' : 'знаков' }}.</template>
		</span>
	</label>
</template>
