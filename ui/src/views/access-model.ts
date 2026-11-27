import type { components } from '../../generated/management';

export type AccessSchema = components['schemas'];

export const accessTabs = [
	{ kind: 'users', topic: 'user', label: 'Пользователи', action: 'Новый пользователь' },
	{ kind: 'principals', topic: 'principal', label: 'S3-принципалы', action: 'Новый принципал' },
	{ kind: 'keys', topic: 'key', label: 'S3-ключи', action: 'Выпустить ключ' },
	{ kind: 'credentials', topic: 'credential', label: 'Профили провайдеров', action: 'Импортировать профиль' },
	{ kind: 'audit', topic: 'audit', label: 'Аудит' },
] as const;

export type AccessTab = (typeof accessTabs)[number];
export type AccessResource = Exclude<AccessTab['kind'], 'audit'>;
export type AccessItem = AccessSchema['User' | 'Principal' | 'Key' | 'Credential'];
export type BucketGrant = AccessSchema['BucketGrant'];
export type AccessSecret = AccessSchema['KeySecret' | 'CredentialSecret'];
export type AccessOutcome =
	{ type: 'secret'; pair: AccessSecret; revision: string } | { type: 'replay'; key: AccessSchema['Key'] } | { type: 'operation'; path: string | null };

export type AccessAction =
	| { kind: AccessResource; type: 'create' }
	| { kind: 'users'; type: 'edit' | 'password'; item: AccessSchema['User'] }
	| { kind: 'principals'; type: 'edit' | 'remove'; item: AccessSchema['Principal'] }
	| { kind: 'keys'; type: 'edit' | 'remove' | 'reveal' | 'replace'; item: AccessSchema['Key'] }
	| { kind: 'credentials'; type: 'edit' | 'remove' | 'reveal' | 'rotate'; item: AccessSchema['Credential'] };

export const roleLabels: Record<AccessSchema['Role'], string> = {
	full_access : 'Полный доступ',
	read_only   : 'Только просмотр',
};

export const applyLabels: Record<AccessSchema['ApplyState'], string> = {
	pending  : 'Ожидает проверки',
	applying : 'Применяется',
	applied  : 'Применён',
	partial  : 'Применён частично',
	blocked  : 'Заблокирован',
	failed   : 'Ошибка применения',
};

export const permissionLabels: Record<AccessSchema['S3Permission'], string> = {
	list_bucket     : 'Список объектов',
	get_object      : 'Чтение объекта',
	head_object     : 'Метаданные объекта',
	put_object      : 'Запись объекта',
	delete_object   : 'Удаление объекта',
	copy_object     : 'Копирование объекта',
	multipart_write : 'Составная загрузка',
	list_multipart  : 'Список загрузок и частей',
	list_versions   : 'Список версий',
	get_version     : 'Чтение версии',
	delete_version  : 'Удаление версии',
};

const readOperations: AccessSchema['S3Permission'][] = ['list_bucket', 'get_object', 'head_object', 'list_versions', 'get_version'];

export type GrantMode = AccessSchema['SimpleBucketGrant']['access'] | 'advanced';

export const grantLabels: Record<GrantMode, string> = {
	read_only  : 'Чтение',
	read_write : 'Чтение и запись',
	advanced   : 'Расширенный',
};

export function grantMode(grant: BucketGrant): GrantMode {
	return grant.mode === 'simple' ? grant.access : 'advanced';
}

export function grantWithMode(grant: BucketGrant, mode: GrantMode): BucketGrant {
	if (mode !== 'advanced') return { bucketId: grant.bucketId, mode: 'simple', access: mode };
	if (grant.mode === 'advanced') return grant;

	const operations = grant.access === 'read_only' ? [...readOperations] : (Object.keys(permissionLabels) as AccessSchema['S3Permission'][]);

	return { bucketId: grant.bucketId, mode: 'advanced', operations };
}

export function keyCreationSecret(status: number, result: AccessSchema['KeyCreated'] | AccessSchema['Key']) {
	if (status !== 201 || !('sensitive' in result)) return null;
	return result.sensitive.keyId === result.key.id && result.sensitive.accessKeyId === result.key.accessKeyId ? result.sensitive : null;
}

export function utcExpiry(value: string): string | null {
	if (!value) return null;

	const normalized = value.length === 16 ? `${value}:00` : value;
	const date = new Date(`${normalized}Z`);

	if (!Number.isFinite(date.getTime()) || date.toISOString().slice(0, 19) !== normalized) {
		throw new Error('Укажите действительные дату и время в UTC.');
	}

	return date.toISOString();
}

export function keyState(key: AccessSchema['Key'], now: number): 'active' | 'expired' | 'revoked' {
	if (key.state === 'revoked') return 'revoked';
	if (!key.expiresAt) return 'active';

	const hasFractionBeyondMilliseconds = /\.\d{3}\d*[1-9]\d*Z$/.test(key.expiresAt);
	const deadline = Date.parse(key.expiresAt) + Number(hasFractionBeyondMilliseconds);

	return now >= deadline ? 'expired' : 'active';
}

export const keyStateLabels = {
	active  : 'Действует',
	expired : 'Срок истёк',
	revoked : 'Отозван',
};

const utcFormatter = new Intl.DateTimeFormat('ru-RU', { dateStyle: 'short', timeStyle: 'medium', timeZone: 'UTC' });

export function utcLabel(value: string | null): string {
	if (!value) return 'Без срока';

	const timestamp = Date.parse(value);

	return Number.isFinite(timestamp) ? utcFormatter.format(timestamp) : 'Время неизвестно';
}

export function pagePath(collection: string, cursor: string | null): string {
	const query = new URLSearchParams({ pageSize: '50' });

	if (cursor) query.set('cursor', cursor);
	return `/${collection}?${query}`;
}
