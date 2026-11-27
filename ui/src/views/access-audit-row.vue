<script setup lang="ts">
	import { RouterLink } from 'vue-router';

	import { auditActions, auditOutcomes, auditResources } from './access-audit';
	import { utcLabel, type AccessSchema } from './access-model';

	defineProps<{ item: AccessSchema['AuditRecord'] }>();
</script>

<template>
	<td>
		<time :datetime="item.occurredAt">{{ utcLabel(item.occurredAt) }}</time>
	</td>
	<th scope="row">
		<strong>{{ auditActions[item.action] }}</strong>
	</th>
	<td>
		<span class="pill" :data-outcome="item.outcome">{{ auditOutcomes[item.outcome] }}</span>
	</td>
	<td>
		<div v-if="item.resource">
			{{ auditResources[item.resource.resourceType] }}
			<small v-if="item.resource.resourceId" class="mono muted access-break">{{ item.resource.resourceId }}</small>
		</div>
		<small v-if="item.actorUserId" class="muted access-break"
			>Оператор <span class="mono">{{ item.actorUserId }}</span></small
		>
		<span v-if="!item.resource && !item.actorUserId" class="muted">Нет данных</span>
	</td>
	<td>
		<p v-if="item.reason" class="access-break">{{ item.reason }}</p>
		<RouterLink v-if="item.operationId" :to="`/operations/${item.operationId}`">Открыть операцию</RouterLink>
		<small v-if="item.requestId" class="muted access-break"
			>Запрос <span class="mono">{{ item.requestId }}</span></small
		>
		<span v-if="!item.reason && !item.operationId && !item.requestId" class="muted">Нет данных</span>
	</td>
</template>
