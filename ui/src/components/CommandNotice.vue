<script setup lang="ts">
	import type { ApiError } from '../api/client';

	defineProps<{ error: ApiError | null; canRetry?: boolean; pending?: boolean }>();
	defineEmits<{ retry: []; reload: []; discard: [] }>();
</script>

<template>
	<div v-if="error" class="command-error" role="alert">
		<strong>{{ error.status === 412 ? 'Конфигурация изменилась' : pending ? 'Исход запроса уточняется' : error.message }}</strong>
		<p v-if="error.status === 412">Перечитайте текущее состояние, сравните его с черновиком и подтвердите правку заново.</p>
		<p v-else-if="pending">Можно проверить текущее состояние и повторить ту же команду. Идентификатор команды сохранён в этой вкладке.</p>
		<ul v-if="error.details?.length">
			<li v-for="(item, index) in error.details" :key="index">
				{{ item.reason }} <code>{{ item.capability }}</code>
			</li>
		</ul>
		<p class="meta-row">
			<code>{{ error.code }}</code
			><span v-if="error.requestId"
				>Запрос <code>{{ error.requestId }}</code></span
			>
		</p>
		<div class="actions">
			<button v-if="error.status === 412" class="button small" type="button" @click="$emit('reload')">Загрузить текущие значения</button>
			<button v-if="canRetry" class="button small" type="button" @click="$emit('retry')">Повторить ту же команду</button>
			<button v-if="pending" class="button small" type="button" @click="$emit('discard')">Проверить состояние</button>
		</div>
	</div>
</template>
