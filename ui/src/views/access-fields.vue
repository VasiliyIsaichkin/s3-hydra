<script setup lang="ts">
	import AccessGrants from './access-grants.vue';
	import { roleLabels, type AccessAction } from './access-model';
	import AccessPicker from './access-picker.vue';
	import type { AccessDraft, SensitiveDraft } from './access-actions';

	const { action }     = defineProps<{ action: AccessAction; disabled: boolean; draft: AccessDraft; sensitive: SensitiveDraft }>();
	const named          = action.type === 'create' || action.type === 'edit' || action.type === 'replace';
	const needsPassword  = action.kind === 'users' && (action.type === 'create' || action.type === 'password');
	const needsPair      = action.kind === 'credentials' && (action.type === 'create' || action.type === 'rotate');
	const editsGrants    = named && (action.kind === 'keys' || action.kind === 'principals');
	const editsPrincipal = (action.kind === 'credentials' && named) || (action.kind === 'keys' && action.type === 'create');
</script>

<template>
	<fieldset :disabled="disabled" class="access-fields">
		<label v-if="named" class="field" for="access-name">
			<span>{{ action.kind === 'users' ? 'Отображаемое имя' : 'Название' }}</span>
			<input id="access-name" v-model="draft.name" maxlength="400" required />
		</label>
		<template v-if="named && action.kind === 'users'">
			<label class="field" for="access-login">
				<span>Логин</span>
				<input id="access-login" v-model="draft.login" autocapitalize="none" spellcheck="false" maxlength="256" required />
			</label>
			<label class="field" for="access-role">
				<span>Роль в панели</span>
				<select id="access-role" v-model="draft.role">
					<option v-for="(label, role) in roleLabels" :key="role" :value="role">{{ label }}</option>
				</select>
			</label>
		</template>
		<label v-if="named && (action.kind === 'users' || action.kind === 'principals')" class="access-check">
			<input id="access-enabled" v-model="draft.enabled" type="checkbox" />
			<span>Учётная запись активна</span>
		</label>
		<label v-if="needsPassword" class="field" for="access-password">
			<span>{{ action.type === 'password' ? 'Новый пароль' : 'Пароль' }}</span>
			<input
				id="access-password"
				v-model="sensitive.password"
				type="password"
				minlength="12"
				maxlength="2048"
				autocomplete="new-password"
				data-access-sensitive
				required
			/>
			<span class="muted">От 12 до 1024 символов</span>
		</label>
		<AccessPicker
			v-if="editsPrincipal"
			id="access-principal"
			v-model="draft.principalId"
			kind="principals"
			label="Клиентский S3-принципал"
			:optional="action.kind === 'credentials'"
		/>
		<p v-if="editsPrincipal && action.kind === 'credentials'" class="muted">
			Привязка разрешает использовать эту пару для клиентского S3-входа при соответствующем режиме аутентификации.
		</p>
		<div v-if="needsPair" class="field-grid">
			<label class="field" for="access-key-id">
				<span>Access Key ID</span>
				<input
					id="access-key-id"
					v-model="sensitive.accessKeyId"
					type="password"
					autocomplete="off"
					maxlength="256"
					spellcheck="false"
					data-access-sensitive
					required
				/>
			</label>
			<label class="field" for="access-key-secret">
				<span>Secret Key</span>
				<input
					id="access-key-secret"
					v-model="sensitive.secretAccessKey"
					type="password"
					autocomplete="off"
					maxlength="8192"
					data-access-sensitive
					required
				/>
			</label>
		</div>
		<label v-if="action.kind === 'keys' && action.type === 'edit'" class="field" for="access-expiry">
			<span>Дата и время окончания (UTC)</span>
			<input id="access-expiry" v-model="draft.expiry" type="datetime-local" step="1" />
			<span class="muted">Пустое поле означает бессрочный доступ.</span>
		</label>
		<template v-if="editsGrants">
			<p v-if="action.kind === 'keys'" class="muted">Эффективный доступ ограничен правами принципала и возможностями бакета.</p>
			<AccessGrants v-model="draft.grants" />
		</template>
		<label v-if="action.type === 'reveal'" class="field" for="access-reason">
			<span>Причина раскрытия</span>
			<textarea id="access-reason" v-model="sensitive.reason" rows="3" maxlength="2048" data-access-sensitive required />
		</label>
	</fieldset>
</template>
