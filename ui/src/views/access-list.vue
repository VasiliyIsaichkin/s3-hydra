<script setup lang="ts">
	import { NButton } from 'naive-ui';
	import { onMounted, onScopeDispose, ref, shallowRef } from 'vue';

	import AccessAuditRow from './access-audit-row.vue';
	import AccessCredentialRow from './access-credential-row.vue';
	import AccessEditor from './access-editor.vue';
	import AccessKeyRow from './access-key-row.vue';
	import { grantLabels, grantMode, permissionLabels, roleLabels, type AccessAction, type AccessSchema, type AccessTab } from './access-model';
	import { useAccessPage } from './access-pages';

	const props = defineProps<{ tab: AccessTab; verified: boolean }>();
	type Page = AccessSchema['UserPage' | 'PrincipalPage' | 'KeyPage' | 'CredentialPage' | 'AuditPage'];

	const { data, error, loading, pageNumber, next, previous, first } = useAccessPage<Page>(props.tab.kind, props.tab.topic);
	const action                                                      = shallowRef<AccessAction | null>(null);
	const editorId                                                    = ref(0);
	const now                                                         = ref(Date.now());

	let clock: ReturnType<typeof setInterval> | undefined;

	const empty = {
		users       : 'Пользователей пока нет.',
		principals  : 'S3-принципалов пока нет.',
		keys        : 'S3-ключей пока нет.',
		credentials : 'Профилей провайдеров пока нет.',
		audit       : 'В журнале пока нет записей.',
	};

	onMounted(() => {
		if (props.tab.kind === 'keys')
			clock = setInterval(() => {
				now.value = Date.now();
			}, 1000);
	});

	onScopeDispose(() => clearInterval(clock));

	function open(nextAction: AccessAction) {
		if (nextAction.type === 'reveal' && nextAction.kind === 'keys' && nextAction.item.state === 'revoked') return;
		editorId.value++;
		action.value = nextAction;
	}
</script>

<template>
	<section v-show="verified" class="panel access-list" :aria-label="tab.label">
		<div class="panel-head access-toolbar">
			<h2>{{ tab.label }}</h2>
			<NButton v-if="'action' in tab" type="primary" data-testid="access-create" @click="open({ kind: tab.kind, type: 'create' })">{{
				tab.action
			}}</NButton>
		</div>
		<div v-if="error" class="access-list-feedback" role="alert">
			<span class="error-text">{{ error.code === 'PageCursorExpired' ? 'Список изменился. Вернитесь к первой странице.' : error.message }}</span>
			<NButton size="small" @click="first">{{ pageNumber > 1 ? 'К первой странице' : 'Обновить' }}</NButton>
		</div>
		<p v-if="loading && !data" class="empty-state" role="status">Загружаем записи…</p>
		<p v-else-if="data && !data.items.length" class="empty-state">{{ empty[tab.kind] }}</p>
		<div v-else-if="data?.items.length" class="scroll-table" tabindex="0" role="region" :aria-label="tab.label" :aria-busy="loading">
			<table class="record-table" data-testid="access-table">
				<thead>
					<tr v-if="tab.kind === 'audit'">
						<th scope="col">Время (UTC)</th>
						<th scope="col">Действие</th>
						<th scope="col">Результат</th>
						<th scope="col">Ресурс и оператор</th>
						<th scope="col">Подробности</th>
					</tr>
					<tr v-else>
						<th scope="col">{{ tab.kind === 'users' ? 'Пользователь' : 'Название' }}</th>
						<th scope="col">{{ tab.kind === 'users' ? 'Роль в панели' : tab.kind === 'credentials' ? 'Привязки' : 'Права на бакеты' }}</th>
						<th scope="col">Состояние</th>
						<th scope="col">Действия</th>
					</tr>
				</thead>
				<tbody>
					<tr v-for="item in data.items" :key="item.id" data-testid="access-row" :data-resource-id="item.id">
						<template v-if="'login' in item">
							<th scope="row">
								<strong>{{ item.displayName }}</strong
								><small class="muted mono access-break">{{ item.login }}</small>
							</th>
							<td>{{ roleLabels[item.role] }}</td>
							<td>
								<span class="pill">{{ item.enabled ? 'Активен' : 'Отключён' }}</span>
							</td>
							<td class="access-actions-cell">
								<div class="actions">
									<NButton size="small" data-testid="access-edit" @click="open({ kind: 'users', type: 'edit', item })">Редактировать</NButton>
									<NButton size="small" data-testid="access-password" @click="open({ kind: 'users', type: 'password', item })"
										>Сбросить пароль</NButton
									>
								</div>
							</td>
						</template>
						<AccessKeyRow v-else-if="'accessKeyId' in item" :item="item" :now="now" @open="open" />
						<template v-else-if="'grants' in item">
							<th scope="row">
								<strong>{{ item.name }}</strong
								><small class="muted mono access-break">{{ item.id }}</small>
							</th>
							<td>
								<details v-if="item.grants.length" class="access-details">
									<summary>Бакетов с заданными правами {{ item.grants.length }}</summary>
									<ul>
										<li v-for="grant in item.grants" :key="grant.bucketId" class="access-break">
											<span class="mono">{{ grant.bucketId }}</span> ({{ grantLabels[grantMode(grant)] }})
											<small v-if="grant.mode === 'advanced'" class="muted">{{
												grant.operations.map((permission) => permissionLabels[permission]).join(', ') || 'Операции не выбраны'
											}}</small>
										</li>
									</ul>
								</details>
								<span v-else class="muted">Прав на бакеты нет</span>
							</td>
							<td>
								<span class="pill">{{ item.enabled ? 'Активен' : 'Отключён' }}</span>
							</td>
							<td class="access-actions-cell">
								<div class="actions">
									<NButton size="small" data-testid="access-edit" @click="open({ kind: 'principals', type: 'edit', item })"
										>Редактировать</NButton
									>
									<NButton size="small" data-testid="access-remove" @click="open({ kind: 'principals', type: 'remove', item })"
										>Удалить</NButton
									>
								</div>
							</td>
						</template>
						<AccessCredentialRow v-else-if="'sourceIds' in item" :item="item" @open="open" />
						<AccessAuditRow v-else :item="item" />
					</tr>
				</tbody>
			</table>
		</div>
		<nav v-if="pageNumber > 1 || data?.nextCursor" class="list-foot" aria-label="Страницы таблицы">
			<NButton size="small" :disabled="pageNumber === 1" @click="previous">Назад</NButton>
			<span class="muted" aria-live="polite">Страница {{ pageNumber }}</span>
			<NButton size="small" :disabled="!data?.nextCursor || loading || !!error" @click="next">Далее</NButton>
		</nav>
	</section>
	<AccessEditor v-if="action" :key="editorId" :action="action" @close="action = null" @follow="open" />
</template>
