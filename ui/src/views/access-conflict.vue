<script setup lang="ts">
	import { NButton } from 'naive-ui';

	import { applyLabels, grantLabels, grantMode, roleLabels, utcLabel, type AccessItem } from './access-model';

	defineProps<{ revision: string; latest: AccessItem | null; loading: boolean }>();

	const emit = defineEmits<{ adopt: []; refresh: [] }>();
</script>

<template>
	<section class="access-stack" data-testid="access-conflict">
		<p role="alert">Запись изменилась. Черновик сохранён.</p>
		<p class="muted access-break">
			Исходная ревизия <code>{{ revision }}</code>
		</p>
		<div v-if="latest" class="access-stack">
			<p class="access-break">
				Текущая ревизия <code>{{ latest.revision }}</code>
			</p>
			<p>{{ 'displayName' in latest ? latest.displayName : latest.name }}</p>
			<p v-if="'login' in latest">{{ latest.login }} ({{ roleLabels[latest.role] }})</p>
			<p v-if="'enabled' in latest">{{ latest.enabled ? 'Активен' : 'Отключён' }}</p>
			<p v-if="'expiresAt' in latest">{{ latest.state === 'revoked' ? 'Ключ отозван' : `Срок действия ${utcLabel(latest.expiresAt)}` }}</p>
			<p v-if="'applyState' in latest">{{ applyLabels[latest.applyState] }}, поколение {{ latest.generation }}</p>
			<ul v-if="'grants' in latest && latest.grants.length">
				<li v-for="grant in latest.grants" :key="grant.bucketId" class="access-break">
					<code>{{ grant.bucketId }}</code> ({{ grantLabels[grantMode(grant)] }})
					<template v-if="grant.mode === 'advanced'"> {{ grant.operations.join(', ') }}</template>
				</li>
			</ul>
			<NButton size="small" :disabled="'state' in latest && latest.state === 'revoked'" @click="emit('adopt')">Взять новую ревизию</NButton>
		</div>
		<NButton v-else size="small" :loading="loading" @click="emit('refresh')">Перечитать запись</NButton>
	</section>
</template>
