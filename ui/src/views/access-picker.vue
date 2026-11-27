<script setup lang="ts">
	import { NButton } from 'naive-ui';
	import { computed, ref } from 'vue';

	import { useAccessPage } from './access-pages';
	import type { AccessSchema } from './access-model';

	const props = defineProps<{
		label     : string;
		id        : string;
		kind      : 'buckets' | 'principals';
		optional? : boolean;
		occupied? : string[];
	}>();
	const selection = defineModel<string>({ required: true });
	const manual    = ref(false);
	const { data, error, loading, pageNumber, next, previous, first } = useAccessPage<AccessSchema['BucketPage' | 'PrincipalPage']>(
		props.kind,
		props.kind === 'buckets' ? 'bucket' : 'principal',
	);
	const names   = ref(new Map<string, string>());
	const options = computed(() => (data.value?.items ?? []).filter((item) => (!('enabled' in item) || item.enabled) && !props.occupied?.includes(item.id)));

	function select(event: Event) {
		const target = event.target as HTMLSelectElement;
		selection.value = target.value;

		if (target.value) names.value.set(target.value, target.selectedOptions[0]?.textContent ?? target.value);
	}
</script>

<template>
	<div class="access-picker">
		<label class="field" :for="id">
			<span>{{ label }}</span>
			<input v-if="manual" :id="id" v-model.trim="selection" type="text" autocomplete="off" spellcheck="false" maxlength="36" :required="!optional" />
			<select v-else :id="id" :value="selection" :required="!optional" @change="select">
				<option value="">{{ optional ? 'Без привязки' : 'Выберите из списка' }}</option>
				<option v-if="selection && !options.some((item) => item.id === selection)" :value="selection">{{ names.get(selection) ?? selection }}</option>
				<option v-for="item in options" :key="item.id" :value="item.id">{{ item.name }}</option>
			</select>
		</label>
		<div class="actions">
			<NButton v-if="!manual && pageNumber > 1" size="tiny" @click="previous">Предыдущая страница</NButton>
			<NButton v-if="!manual && data?.nextCursor" size="tiny" :disabled="loading || !!error" @click="next">Следующая страница</NButton>
			<NButton v-if="!manual && error" size="tiny" @click="first">Обновить список</NButton>
			<NButton text size="small" :aria-controls="id" @click="manual = !manual">{{ manual ? 'Выбрать из списка' : 'Указать UUID' }}</NButton>
		</div>
		<p v-if="!manual && error" class="error-text" role="status">{{ error.message }}</p>
		<p v-else-if="!manual && loading && !data" class="muted" role="status">Загружаем варианты…</p>
	</div>
</template>
