<script setup lang="ts">
	import { NButton } from 'naive-ui';
	import { RouterLink } from 'vue-router';

	import { applyLabels, type AccessAction, type AccessSchema } from './access-model';

	defineProps<{ item: AccessSchema['Credential'] }>();

	const emit = defineEmits<{ open: [action: AccessAction] }>();
</script>

<template>
	<th scope="row">
		<strong>{{ item.name }}</strong
		><small class="muted mono access-break">{{ item.id }}</small>
	</th>
	<td>
		<div v-if="item.clientPrincipalId">
			Клиентский S3-принципал<small class="mono muted access-break">{{ item.clientPrincipalId }}</small>
		</div>
		<div v-else>Для источников</div>
		<details v-if="item.sourceIds.length" class="access-details">
			<summary>Источников {{ item.sourceIds.length }}</summary>
			<ul>
				<li v-for="sourceId in item.sourceIds" :key="sourceId" class="access-break">
					<RouterLink :to="`/sources/${sourceId}`">{{ sourceId }}</RouterLink>
				</li>
			</ul>
		</details>
	</td>
	<td>
		<span class="pill">{{ applyLabels[item.applyState] }}</span>
		<small class="muted"
			>Желаемое поколение <span class="mono">{{ item.generation }}</span></small
		>
		<small class="muted"
			>Применённое поколение <span class="mono">{{ item.appliedGeneration ?? '—' }}</span></small
		>
		<small v-if="item.reason" class="muted">{{ item.reason }}</small>
	</td>
	<td class="access-actions-cell">
		<div class="actions">
			<NButton size="small" data-testid="access-edit" @click="emit('open', { kind: 'credentials', type: 'edit', item })">Редактировать</NButton>
			<NButton size="small" data-testid="access-rotate" @click="emit('open', { kind: 'credentials', type: 'rotate', item })">Заменить пару</NButton>
			<NButton size="small" data-testid="access-reveal" @click="emit('open', { kind: 'credentials', type: 'reveal', item })">Раскрыть пару</NButton>
			<NButton size="small" data-testid="access-remove" @click="emit('open', { kind: 'credentials', type: 'remove', item })">Удалить</NButton>
		</div>
	</td>
</template>
