import { expect, test } from 'bun:test';

import { effectScope } from 'vue';

import { api } from '../src/api/client';
import { refreshTopics, useQuery } from '../src/api/query';
import { useSession } from '../src/api/session';

test('same-resource invalidations allow the first read to finish and request one refresh', async () => {
	const current = api.get;
	const auth = useSession();
	const scope = effectScope();
	const requests: { signal?: AbortSignal; finish: (value: number) => void }[] = [];
	api.get = <T>(_path: string, signal?: AbortSignal) => new Promise<T>((resolve) => requests.push({ signal, finish: (value) => resolve(value as T) }));

	auth.state.session = {
		authorizationGeneration : '1',
		csrfToken               : 'fixture',
		expiresAt               : '2099-01-01T00:00:00Z',
		issuedAt                : '2026-11-27T00:00:00Z',
		user                    : { displayName: 'Тест', id: 'fixture', login: 'fixture', revision: 'scope', role: 'full_access' },
	};

	try {
		const query = scope.run(() => useQuery<number>('/status', ['status']))!;

		for (let index = 0; index < 8; index++) refreshTopics(['status']);
		expect(requests).toHaveLength(1);
		expect(requests[0]?.signal?.aborted).toBe(false);
		requests[0]?.finish(1);
		await Bun.sleep(0);
		expect(query.data.value).toBe(1);
		expect(requests).toHaveLength(2);
		requests[1]?.finish(2);
		await Bun.sleep(0);
		expect(query.data.value).toBe(2);
	} finally {
		scope.stop();

		for (const request of requests) request.finish(0);
		auth.state.session = null;
		api.get = current;
	}
});
