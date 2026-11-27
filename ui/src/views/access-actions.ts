import { utcExpiry, type AccessAction, type AccessResource, type AccessSchema, type BucketGrant } from './access-model';

export type AccessDraft = {
	name        : string;
	login       : string;
	role        : AccessSchema['Role'];
	enabled     : boolean;
	principalId : string;
	grants      : BucketGrant[];
	expiry      : string;
};

export type SensitiveDraft = { password: string; accessKeyId: string; secretAccessKey: string; reason: string };

export type AccessWrite = {
	method    : 'POST' | 'PATCH' | 'DELETE';
	path      : string;
	body?     : unknown;
	revision? : string;
};

export function accessDraft(action: AccessAction): AccessDraft {
	const empty: AccessDraft = { name: '', login: '', role: 'read_only', enabled: true, principalId: '', grants: [], expiry: '' };

	if (action.type === 'create') return empty;

	const item = action.item;

	if ('login' in item) return { ...empty, name: item.displayName, login: item.login, role: item.role, enabled: item.enabled };
	if ('clientPrincipalId' in item) return { ...empty, name: item.name, principalId: item.clientPrincipalId ?? '' };
	if ('enabled' in item) return { ...empty, name: item.name, enabled: item.enabled, grants: item.grants };
	return {
		...empty,
		name        : action.type === 'replace' ? `${Array.from(item.name).slice(0, 191).join('')} (замена)` : item.name,
		principalId : item.principalId,
		grants      : item.grants,
		expiry      : item.expiresAt?.slice(0, 19) ?? '',
	};
}

export function accessHeading(action: AccessAction): string {
	if (action.type === 'password') return 'Сбросить пароль';
	if (action.type === 'reveal') return 'Раскрыть Secret Key';
	if (action.type === 'replace') return 'Выпустить ключ на замену';
	if (action.type === 'rotate') return 'Заменить пару ключей';
	if (action.type === 'remove') {
		if (action.kind === 'keys') return 'Отозвать S3-ключ';
		return action.kind === 'credentials' ? 'Удалить профиль' : 'Удалить принципала';
	}

	const headings = {
		users       : ['Новый пользователь', 'Редактировать пользователя'],
		principals  : ['Новый S3-принципал', 'Редактировать принципала'],
		keys        : ['Выпустить S3-ключ', 'Редактировать S3-ключ'],
		credentials : ['Импортировать профиль', 'Редактировать профиль'],
	};

	return headings[action.kind][action.type === 'create' ? 0 : 1]!;
}

function text(value: string, label: string, maximum: number, minimum = 1): string {
	const length = Array.from(value).length;

	if (length < minimum || length > maximum) throw new Error(`${label} должен содержать от ${minimum} до ${maximum} символов.`);
	return value;
}

function uuid(value: string): string {
	if (!/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value)) throw new Error('Выберите S3-принципала или введите его UUID.');
	return value.toLowerCase();
}

function keyPair(draft: SensitiveDraft): AccessSchema['ImportedKeyPair'] {
	return {
		accessKeyId     : text(draft.accessKeyId, 'Access Key ID', 128),
		secretAccessKey : text(draft.secretAccessKey, 'Secret Key', 4096),
	};
}

function password(draft: SensitiveDraft): string {
	return text(draft.password, 'Пароль', 1024, 12);
}

function copyGrants(grants: BucketGrant[]): BucketGrant[] {
	return grants.map((grant) => (grant.mode === 'advanced' ? { ...grant, operations: [...grant.operations] } : { ...grant }));
}

function createBody(kind: AccessResource, draft: AccessDraft, sensitive: SensitiveDraft) {
	const name = text(draft.name, 'Название', 200);

	switch (kind) {
		case 'users':
			return {
				login       : text(draft.login, 'Логин', 128),
				displayName : name,
				role        : draft.role,
				enabled     : draft.enabled,
				password    : password(sensitive),
			} satisfies AccessSchema['UserCreate'];

		case 'principals':
			return { name, enabled: draft.enabled, grants: copyGrants(draft.grants) } satisfies AccessSchema['PrincipalCreate'];

		case 'credentials':
			return {
				name,
				keyPair           : keyPair(sensitive),
				clientPrincipalId : draft.principalId ? uuid(draft.principalId) : null,
			} satisfies AccessSchema['CredentialCreate'];

		case 'keys':
			if (!draft.grants.length) throw new Error('Добавьте права хотя бы для одного логического бакета.');
			return { name, principalId: uuid(draft.principalId), grants: copyGrants(draft.grants) } satisfies AccessSchema['KeyCreate'];
	}
}

function patchUser(draft: AccessDraft, original: AccessDraft): AccessSchema['UserPatch'] {
	const body: AccessSchema['UserPatch'] = {};

	if (draft.name !== original.name) body.displayName = text(draft.name, 'Отображаемое имя', 200);
	if (draft.login !== original.login) body.login = text(draft.login, 'Логин', 128);
	if (draft.role !== original.role) body.role = draft.role;
	if (draft.enabled !== original.enabled) body.enabled = draft.enabled;
	return body;
}

function patchResource(kind: Exclude<AccessResource, 'users'>, draft: AccessDraft, original: AccessDraft) {
	const body: AccessSchema['PrincipalPatch'] & AccessSchema['KeyPatch'] & AccessSchema['CredentialPatch'] = {};

	if (draft.name !== original.name) body.name = text(draft.name, 'Название', 200);
	if (kind === 'credentials') {
		if (draft.principalId !== original.principalId) body.clientPrincipalId = draft.principalId ? uuid(draft.principalId) : null;
		return body;
	}

	if (JSON.stringify(draft.grants) !== JSON.stringify(original.grants)) body.grants = copyGrants(draft.grants);
	if (kind === 'principals' && draft.enabled !== original.enabled) body.enabled = draft.enabled;
	if (kind === 'keys' && draft.expiry !== original.expiry) body.expiresAt = utcExpiry(draft.expiry);
	return body;
}

export function prepareAccessWrite(action: AccessAction, draft: AccessDraft, original: AccessDraft, sensitive: SensitiveDraft, revision: string): AccessWrite {
	if (action.type === 'create' || action.type === 'replace') {
		return { method: 'POST', path: `/${action.kind}`, body: createBody(action.kind, draft, sensitive) };
	}

	const path = `/${action.kind}/${action.item.id}`;

	switch (action.type) {
		case 'remove':
			return { method: 'DELETE', path, revision };

		case 'password':
			return { method: 'POST', path: `${path}/password`, body: { newPassword: password(sensitive) }, revision };

		case 'reveal':
			return { method: 'POST', path: `${path}/reveal`, body: { reason: text(sensitive.reason.trim(), 'Текст причины', 1024) }, revision };

		case 'rotate':
			return { method: 'PATCH', path, body: { keyPair: keyPair(sensitive) }, revision };

		case 'edit': {
			const body = action.kind === 'users' ? patchUser(draft, original) : patchResource(action.kind, draft, original);

			if (!Object.keys(body).length) throw new Error('Измените хотя бы одно поле.');
			return { method: 'PATCH', path, body, revision };
		}
	}
}
