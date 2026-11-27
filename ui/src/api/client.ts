import type { components } from '../../generated/management';

type Schema = components['schemas'];
type Mutation = 'POST' | 'PATCH' | 'DELETE';
type WriteOptions = { revision?: string; key?: string; signal?: AbortSignal };

let csrf: string | null = null;
let scope = new AbortController();
let unauthorized: (() => void) | undefined;

export class ApiError extends Error {
	constructor(
		readonly status     : number,
		readonly code       : string,
		message             : string,
		readonly requestId? : string,
		readonly details?   : Schema['ErrorDetail'][],
		readonly retryAfter : string | null = null,
	) {
		super(message);
	}
}

export function asApiError(error: unknown): ApiError {
	if (error instanceof ApiError) return error;
	return new ApiError(0, 'NetworkError', 'Связь с панелью прервалась. Результат запроса пока неизвестен.');
}

export function apiSession(value: string | null) {
	csrf = value;

	scope.abort();
	scope = new AbortController();
}

export function onUnauthorized(callback: () => void) {
	unauthorized = callback;
}

export function apiPath(path: string): string {
	if (!path.startsWith('/') || path.startsWith('//') || path.includes('\\') || path.includes('#')) throw new TypeError('Некорректный маршрут API');

	const value = '/api/v1' + path;

	if (!new URL(value, 'https://local.invalid').pathname.startsWith('/api/v1/')) throw new TypeError('Некорректный маршрут API');
	return value;
}

async function request<T>(path: string, method: 'GET' | Mutation, body?: unknown, options?: WriteOptions) {
	const headers = new Headers({ Accept: 'application/json' });

	if (body !== undefined) headers.set('Content-Type', 'application/json');
	if (method !== 'GET') {
		if (path !== '/auth/login' && csrf) headers.set('X-CSRF-Token', csrf);
		if (path !== '/auth/login' && path !== '/auth/logout') headers.set('Idempotency-Key', options?.key ?? crypto.randomUUID());
		if (options?.revision) headers.set('If-Match', JSON.stringify(options.revision));
	}

	const signal = options?.signal ? AbortSignal.any([scope.signal, options.signal]) : scope.signal;
	const response = await fetch(apiPath(path), {
		method,
		headers,
		credentials : 'same-origin',
		cache       : 'no-store',
		redirect    : 'error',
		body        : body === undefined ? undefined : JSON.stringify(body),
		signal,
	});

	if (!response.ok) throw await responseError(response, path);
	return {
		data     : (response.status === 204 ? null : await response.json()) as T,
		location : response.headers.get('Location'),
		status   : response.status,
	};
}

export async function responseError(response: Response, path: string): Promise<ApiError> {
	const body: Partial<Schema['Error']> | null = await response.json().catch(() => null);

	if (response.status === 401 && path !== '/auth/login' && path !== '/auth/session') unauthorized?.();

	const description =
		response.status === 401
			? 'Войдите в панель, чтобы продолжить.'
			: response.status === 403
				? 'У вашей роли нет доступа к этому действию.'
				: response.status === 404
					? 'Ресурс недоступен или больше не существует.'
					: response.status === 429
						? 'Панель временно ограничивает частоту запросов.'
						: 'Панель не смогла выполнить запрос.';

	return new ApiError(
		response.status,
		typeof body?.code === 'string' ? body.code : 'HttpError',
		typeof body?.message === 'string' ? body.message : description,
		typeof body?.requestId === 'string' ? body.requestId : undefined,
		Array.isArray(body?.details) ? body.details : undefined,
		response.headers.get('Retry-After'),
	);
}

export const api = {
	async get<T>(path: string, signal?: AbortSignal): Promise<T> {
		return (await request<T>(path, 'GET', undefined, { signal })).data;
	},
	write<T>(method: Mutation, path: string, body?: unknown, options?: WriteOptions) {
		return request<T>(path, method, body, options);
	},
};

export function operationPath(location: string | null): string | null {
	return location && /^\/api\/v1\/operations\/[0-9a-f-]{36}$/i.test(location) ? location.slice('/api/v1'.length) : null;
}
