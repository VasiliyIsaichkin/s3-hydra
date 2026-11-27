<script setup lang="ts">
	import { NButton } from 'naive-ui';
	import { computed } from 'vue';

	import { keyState, keyStateLabels, utcLabel, type AccessAction, type AccessSchema } from './access-model';

	const { item, now } = defineProps<{ item: AccessSchema['Key']; now: number }>();
	const emit          = defineEmits<{ open: [action: AccessAction] }>();
	const state         = computed(() => keyState(item, now));
</script>

<template>
	<th scope="row">
		<strong>{{ item.name }}</strong
		><small class="muted mono access-break">{{ item.accessKeyId }}</small>
	</th>
	<td>
		<div>Бакетов с заданными правами {{ item.grants.length }}</div>
		<small class="muted"
			>Принципал <span class="mono access-break">{{ item.principalId }}</span></small
		>
	</td>
	<td>
		<span class="pill" :data-key-state="state">{{ keyStateLabels[state] }}</span
		><small class="muted">{{ item.expiresAt ? `${utcLabel(item.expiresAt)} UTC` : 'Без срока' }}</small>
	</td>
	<td class="access-actions-cell">
		<div v-if="item.state !== 'revoked'" class="actions">
			<NButton size="small" data-testid="access-edit" @click="emit('open', { kind: 'keys', type: 'edit', item })">Редактировать</NButton>
			<NButton size="small" data-testid="access-reveal" @click="emit('open', { kind: 'keys', type: 'reveal', item })">Раскрыть ключ</NButton>
			<NButton size="small" data-testid="access-rotate" @click="emit('open', { kind: 'keys', type: 'replace', item })">Выпустить замену</NButton>
			<NButton size="small" data-testid="access-remove" @click="emit('open', { kind: 'keys', type: 'remove', item })">Отозвать</NButton>
		</div>
		<span v-else class="muted">Без срока</span>
	</td>
</template>
