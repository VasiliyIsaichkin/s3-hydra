<script setup lang="ts">
	import { NButton } from 'naive-ui';
	import { computed, ref } from 'vue';

	import { grantLabels, grantMode, grantWithMode, permissionLabels, type AccessSchema, type BucketGrant, type GrantMode } from './access-model';
	import AccessPicker from './access-picker.vue';

	const grants    = defineModel<BucketGrant[]>({ required: true });
	const candidate = ref('');
	const error     = ref('');
	const occupied  = computed(() => grants.value.map((item) => item.bucketId));

	function add() {
		const bucketId = candidate.value.toLowerCase();

		if (!/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(bucketId)) {
			error.value = 'Выберите логический бакет или укажите его UUID.';

			return;
		}

		if (occupied.value.includes(bucketId)) {
			error.value = 'Для этого бакета уже заданы права.';

			return;
		}

		grants.value    = [...grants.value, { bucketId, mode: 'simple', access: 'read_only' }];
		candidate.value = '';
		error.value     = '';
	}

	function update(grant: BucketGrant) {
		grants.value = grants.value.map((item) => (item.bucketId === grant.bucketId ? grant : item));
	}

	function changeMode(grant: BucketGrant, event: Event) {
		update(grantWithMode(grant, (event.target as HTMLSelectElement).value as GrantMode));
	}

	function toggle(grant: AccessSchema['AdvancedBucketGrant'], permission: AccessSchema['S3Permission'], event: Event) {
		const checked    = (event.target as HTMLInputElement).checked;
		const operations = checked ? [...grant.operations, permission] : grant.operations.filter((value) => value !== permission);

		update({ ...grant, operations });
	}
</script>

<template>
	<fieldset class="access-grants">
		<legend>Права на логические бакеты</legend>
		<div v-if="!grants.length" class="muted">Бакеты не выбраны</div>
		<div v-for="grant in grants" :key="grant.bucketId" class="access-grant">
			<div class="access-grant-head">
				<span class="mono access-break">{{ grant.bucketId }}</span>
				<NButton
					size="tiny"
					:aria-label="`Убрать права для бакета ${grant.bucketId}`"
					@click="grants = grants.filter((item) => item.bucketId !== grant.bucketId)"
					>Убрать</NButton
				>
			</div>
			<label class="field">
				<span>Профиль доступа</span>
				<select :value="grantMode(grant)" @change="changeMode(grant, $event)">
					<option v-for="(label, value) in grantLabels" :key="value" :value="value">{{ label }}</option>
				</select>
			</label>
			<div v-if="grant.mode === 'advanced'" class="access-permissions">
				<label v-for="(label, permission) in permissionLabels" :key="permission" class="access-check">
					<input type="checkbox" :value="permission" :checked="grant.operations.includes(permission)" @change="toggle(grant, permission, $event)" />
					<span>{{ label }}</span>
				</label>
			</div>
		</div>
		<template v-if="grants.length < 1000">
			<AccessPicker id="access-grant-bucket" v-model="candidate" kind="buckets" label="Добавить бакет" :occupied="occupied" optional />
			<div class="actions">
				<NButton size="small" :disabled="!candidate" data-testid="access-grant-add" @click="add">Добавить права</NButton>
			</div>
			<p v-if="error" class="error-text" role="alert">{{ error }}</p>
		</template>
	</fieldset>
</template>
