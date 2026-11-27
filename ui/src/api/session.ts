import { shallowReactive } from 'vue';

import { api, apiSession, ApiError, onUnauthorized } from './client';
import type { components } from '../../generated/management';

type Session = components['schemas']['Session'];

const state = shallowReactive({ session: null as Session | null, generation: 0, verified: false, checked: false });

let expiryTimer: ReturnType<typeof setTimeout> | undefined;
let verification: Promise<Session | null> | undefined;
let authorizationScope = 0;

function install(session: Session | null) {
	const old = state.session;
	const changed =
		old?.user.id !== session?.user.id ||
		old?.authorizationGeneration !== session?.authorizationGeneration ||
		old?.user.role !== session?.user.role ||
		old?.csrfToken !== session?.csrfToken;

	if (changed) {
		apiSession(session?.csrfToken ?? null);
		state.generation++;
	}

	state.session = session;
	state.verified = session !== null;
	state.checked = true;

	clearTimeout(expiryTimer);

	if (session) expiryTimer = setTimeout(clearSession, Math.max(0, Date.parse(session.expiresAt) - Date.now()));
}

function clearSession() {
	authorizationScope++;
	install(null);
}

onUnauthorized(clearSession);

function suspendSession() {
	if (state.verified) {
		state.verified = false;

		apiSession(state.session?.csrfToken ?? null);
	}
}

async function verifySession(signal?: AbortSignal): Promise<Session | null> {
	if (verification) return verification;

	const scope = authorizationScope;

	verification = api
		.get<Session>('/auth/session', signal)
		.then((session) => {
			if (!signal?.aborted && scope === authorizationScope) install(session);
			return state.session;
		})
		.catch((error: unknown) => {
			if (signal?.aborted || scope !== authorizationScope) return state.session;
			if (error instanceof ApiError && error.status === 401) {
				clearSession();

				return null;
			}

			suspendSession();

			throw error;
		})
		.finally(() => {
			verification = undefined;
		});

	return verification;
}

async function login(login: string, password: string, signal?: AbortSignal) {
	const scope = ++authorizationScope;
	const { data } = await api.write<Session>('POST', '/auth/login', { login, password }, { signal });

	if (!signal?.aborted && scope === authorizationScope) install(data);
}

async function logout() {
	await api.write('POST', '/auth/logout');
	clearSession();
}

const auth = { state, verifySession, login, logout, clearSession, suspendSession };

export function useSession() {
	return auth;
}
