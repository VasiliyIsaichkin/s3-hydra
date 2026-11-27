import assert from 'node:assert/strict';

import { type GeoFixture, type PeerClient } from './p11-client';
import { createUser, P14Client, type Dto } from './p14-client';
import { detachAndPreserve, operationLocation, pageAndSnapshot, preconditionsAndReplay, roleMatrix, siteAndAudit, type Context } from './p14-http-management';
import { boundedDrain, failoverReplay, fullOnlyReplay, invalidAndForeign, roleChangeAndRevoke } from './p14-http-sse';
import type { CaseResult } from './acceptance-gate';
import type { OperationContract } from './p14-results';

export async function httpP14(geo: PeerClient, fixture: GeoFixture, contracts: OperationContract[], record: (rows: CaseResult[]) => Promise<void>) {
	const client = new P14Client(geo);
	const admin = geo.sessions.get(0)!;
	const created = await createUser(client, admin, 'read_only');
	const reader = await client.login(0, created.login, created.password);
	const session = await client.api<Dto['Session']>(0, '/auth/session', { session: reader }, false);

	assert.equal(session.status, 200);
	assert.equal(session.value.user.role, 'read_only');
	assert.equal(session.value.user.id, created.user.id);

	const context = { client, admin, reader, fixture } satisfies Context;

	await record([{ id: 'HTTP:cookie_and_role', pass: true, details: { secureHostOnlyCookie: true, session: 'read_only' } }]);
	await record(await roleMatrix(context, contracts));

	for (const check of [
		preconditionsAndReplay,
		siteAndAudit,
		operationLocation,
		pageAndSnapshot,
		invalidAndForeign,
		failoverReplay,
		fullOnlyReplay,
		roleChangeAndRevoke,
		boundedDrain,
		detachAndPreserve,
	]) {
		console.log(JSON.stringify({ P14: 'http', check: check.name }));

		const result = await check(context);

		await record(Array.isArray(result) ? result : [result]);
	}
}
