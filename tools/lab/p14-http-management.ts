import assert from 'node:assert/strict';

import { PeerClient, type GeoFixture } from './p11-client';
import { native } from './p13-recovery-configuration';
import { ensure, type Dto, type Options, type P14Client, type Reply } from './p14-client';
import { roleId, type OperationContract } from './p14-results';
import { stream } from './p14-stream';
import { control } from './resources';
import { waitFor } from './system';
import type { CaseResult } from './acceptance-gate';

export type Context = {
	client  : P14Client;
	admin   : NonNullable<Options['session']>;
	reader  : NonNullable<Options['session']>;
	fixture : GeoFixture;
};

type ErrorReply = Pick<Dto['Error'], 'code' | 'requestId'>;

const proof = (id: string, details: unknown): CaseResult => ({ id: 'HTTP:' + id, pass: true, details });

function resourcePath(contract: OperationContract, fixture: GeoFixture) {
	const [route] = contract.path.slice('/api/v1/'.length).split('/');
	const id = route === 'buckets' ? fixture.bucket : route === 'sources' ? fixture.sources[0] : route === 'keys' ? fixture.keyId : crypto.randomUUID();

	return contract.path.slice('/api/v1'.length).replace('{id}', id!).replace('{sourceId}', fixture.sources[0]!);
}

async function probeRole(ctx: Context, contract: OperationContract, path: string, role: OperationContract['roles'][number], session?: Context['admin']) {
	const label = contract.operationId + ':' + role;
	const request = { method: contract.method, session };

	if (contract.operationId === 'subscribeEvents' && session) {
		const { feed } = await stream(ctx.client, 0, session);

		try {
			await feed.until((row) => row.kind === 'resync_required');
			assert.equal(await feed.frame(), undefined, label + ' closes after resync');

			return 200;
		} finally {
			await feed.close();
		}
	}

	// Management writes have no side effects when tested through the wrong Origin.
	const read = contract.method === 'GET';
	const permitted = contract.roles.includes(role);
	const sensitive = read && permitted && (role === 'full_access' || contract.operationId === 'getSession');
	const r = await ctx.client.api<ErrorReply>(0, path, { ...request, ...(read ? {} : { origin: 'https://invalid.localhost' }) }, !sensitive);

	if (contract.operationId === 'login' || (permitted && !read)) {
		assert.equal(r.status, 403, label);
		assert.equal(r.value.code, 'OriginRejected', label);
	} else if (!session) assert.equal(r.status, 401, label);
	else if (!permitted) {
		assert.equal(r.status, 403, label);
		assert.equal(r.value.code, 'Forbidden', label);
	} else if (contract.path.includes('{')) ensure([200, 404, 409, 503].includes(r.status), 'safe_read_dispatch:' + label + ':' + r.status);
	else assert.equal(r.status, 200, label + ' collection read');

	return r.status;
}

export async function roleMatrix(ctx: Context, contracts: OperationContract[]) {
	const evidence: CaseResult[] = [];
	const roles = [
		{ role: 'anonymous', session: undefined },
		{ role: 'full_access', session: ctx.admin },
		{ role: 'read_only', session: ctx.reader },
	] as const;

	for (const contract of contracts) {
		const path = resourcePath(contract, ctx.fixture);
		const attempts = [];

		for (const { role, session } of roles) {
			attempts.push({ role, status: await probeRole(ctx, contract, path, role, session), allowedByContract: contract.roles.includes(role) });
		}

		evidence.push({
			id      : roleId(contract),
			pass    : true,
			details : { method: contract.method, route: contract.path, requiredHeaders: contract.requiredHeaders, attempts },
		});
	}

	return evidence;
}

export async function preconditionsAndReplay(c: Context) {
	const path = '/buckets/' + c.fixture.bucket;
	const original = await c.client.api<Dto['Bucket']>(0, path, { session: c.admin });
	const json = { displayName: 'P14 updated through CAS' };
	const method = 'PATCH',
		session = c.admin,
		revision = original.value.revision,
		idempotency = crypto.randomUUID();
	const options = { method, session, json, revision, idempotency } as const;
	const checks = [
		[{ ...options, revision: undefined }, 428],
		[{ ...options, revision: undefined, headers: { 'if-match': 'broken' } }, 400],
		[{ ...options, revision: crypto.randomUUID() }, 412],
		[{ ...options, idempotency: null }, 400],
		[{ ...options, headers: { 'x-csrf-token': 'invalid' } }, 403],
		[{ ...options, rawBody: 'a'.repeat(262145) }, 413],
	] as const;

	for (const [request, status] of checks) assert.equal((await c.client.api<ErrorReply>(0, path, request)).status, status);

	const first = await c.client.api<Dto['Bucket']>(0, path, options);

	assert.equal(first.status, 200, 'bucket PATCH');
	assert.equal(first.value.displayName, json.displayName);
	assert.notEqual(first.value.revision, revision);
	assert.equal(first.headers.get('etag'), `"${first.value.revision}"`);

	const replay = await c.client.api<Dto['Bucket']>(0, path, options);

	assert.equal(replay.status, 200, 'replay with original CAS');
	assert.deepEqual(replay.value, first.value);
	assert.equal((await c.client.api<ErrorReply>(0, path, { ...options, json: { displayName: 'different request' } })).status, 409);

	return proof('preconditions_and_replay', { observed: checks.map(([, status]) => status), replayStatus: replay.status, sameRevision: true });
}

export async function siteAndAudit(c: Context) {
	const result = await c.client.api<Dto['Site']>(0, '/sites', { session: c.admin, method: 'POST', json: { name: 'P14 metadata only' } });

	assert.equal(result.status, 201);
	assert.equal(String(result.value.mode), 'registered');
	assert.equal(result.value.primary, false);

	const path = '/sites/' + result.value.id;
	const renamed = await c.client.api<Dto['Site']>(0, path, {
		session  : c.admin,
		method   : 'PATCH',
		revision : result.value.revision,
		json     : { name: 'P14 registered renamed' },
	});

	assert.equal(renamed.status, 200);
	assert.equal(renamed.value.name, 'P14 registered renamed');

	const requestId = crypto.randomUUID();
	const denied = await c.client.api<ErrorReply>(0, path + '/primary', {
		session  : c.admin,
		method   : 'POST',
		revision : renamed.value.revision,
		headers  : { 'x-request-id': requestId },
		json     : { reason: 'P14 registered primary attempt' },
	});

	assert.equal(denied.status, 409);
	assert.equal(denied.value.code, 'PeerNotConfigured');
	assert.notEqual(denied.value.requestId, requestId);
	assert.equal(denied.headers.get('x-request-id'), denied.value.requestId);

	const expectedRoleDenial = await c.client.api<ErrorReply>(0, '/credentials/' + crypto.randomUUID(), { session: c.reader });

	assert.equal(expectedRoleDenial.status, 403);

	const audit = await c.client.api<Dto['AuditPage']>(0, '/audit?pageSize=1000', { session: c.admin });

	assert.equal(audit.status, 200);

	ensure(
		audit.value.items.some((item) => item.requestId === denied.value.requestId && item.outcome === 'denied'),
		'significant_domain_denial_audit',
	);

	ensure(
		audit.value.items.some((item) => item.requestId === expectedRoleDenial.value.requestId && item.outcome === 'denied'),
		'role_denial_audit',
	);

	ensure(
		audit.value.items.some((item) => ['accepted', 'succeeded'].includes(item.outcome) && item.requestId === renamed.headers.get('x-request-id')),
		'accepted_command_audit',
	);

	return [
		proof('registered_site_and_peer_guard', { status: [result.status, renamed.status, denied.status], primary: false }),
		proof('safe_audit', { audited: ['significant-domain-denial', 'role-denial', 'accepted-command'], serverRequestId: true }),
	];
}

export async function operationLocation(c: Context) {
	const keyPair = { accessKeyId: 'P14-' + crypto.randomUUID(), secretAccessKey: 'P14-local-' + crypto.randomUUID() };
	const created = await c.client.api<Dto['Credential']>(0, '/credentials', {
		session : c.admin,
		method  : 'POST',
		json    : { name: 'P14 unused fixture credential', keyPair },
	});

	assert.equal(created.status, 201);

	const snapshot = await c.client.snapshot(0, c.reader);
	const updated = await c.client.api<Dto['Operation']>(0, '/credentials/' + created.value.id, {
		session  : c.admin,
		method   : 'PATCH',
		revision : created.value.revision,
		json     : { name: 'P14 credential update' },
	});

	assert.equal(updated.status, 202);

	const location = updated.headers.get('location');

	assert.equal(location, '/api/v1/operations/' + updated.value.id);

	const operation = await c.client.api<Dto['Operation']>(0, location!.slice('/api/v1'.length), { session: c.reader });

	assert.equal(operation.status, 200);
	assert.equal(operation.value.id, updated.value.id);
	assert.equal(operation.value.kind, 'credential_update');
	assert.equal(operation.value.state, 'succeeded');
	ensure(!JSON.stringify(operation.value).includes(created.value.id), 'operation_private_target_omitted');

	const observed = await stream(c.client, 0, c.reader, snapshot.eventCursor);

	try {
		const event = await observed.feed.until((row) => row.kind === 'progress' && row.resourceId === operation.value.id);

		ensure(
			event.kind === 'progress' && event.data.operationId === operation.value.id && event.data.revision === operation.value.revision,
			'operation_progress_ref',
		);

		assert.equal(event.data.state, operation.value.state);
		assert.equal(event.data.progress.phase, operation.value.progress.phase);
		ensure(!JSON.stringify(event).includes(created.value.id), 'operation_progress_private_target_omitted');

		return proof('operation_location', {
			status               : [updated.status, operation.status],
			safeKind             : operation.value.kind,
			safeState            : operation.value.state,
			matchedProgressFrame : true,
		});
	} finally {
		await observed.feed.close();
	}
}

export async function pageAndSnapshot(c: Context) {
	const first = await c.client.api<Dto['SitePage']>(0, '/sites?pageSize=1', { session: c.reader });

	assert.equal(first.status, 200);
	ensure(first.value.items.length === 1 && first.value.nextCursor, 'first_site_page_cursor');

	const path = '/sites?pageSize=1&cursor=' + encodeURIComponent(first.value.nextCursor);
	const second = await c.client.api<Dto['SitePage']>(0, path, { session: c.reader });

	assert.equal(second.status, 200);
	assert.equal(second.value.collectionRevision, first.value.collectionRevision);
	assert.notEqual(second.value.items[0]?.id, first.value.items[0]?.id);
	assert.equal((await c.client.api<ErrorReply>(0, path, { session: c.admin })).status, 409);
	assert.equal((await c.client.api<ErrorReply>(0, path.replace('/sites?', '/sources?'), { session: c.reader })).status, 409);
	assert.equal((await c.client.api<ErrorReply>(0, '/sites?pageSize=1&cursor=broken', { session: c.reader })).status, 400);

	const added = await c.client.api<Dto['Site']>(0, '/sites', { session: c.admin, method: 'POST', json: { name: 'P14 pagination changes' } });

	assert.equal(added.status, 201);
	assert.equal((await c.client.api<ErrorReply>(0, path, { session: c.reader })).status, 409);

	const snapshot = await c.client.snapshot(0, c.reader);
	const pages = ['buckets', 'sites', 'sources', 'operations', 'capabilities'] as const;

	assert.deepEqual(snapshot.resourceRevisions.map((v) => v.collection).sort(), ['status', 'settings', ...pages].sort());

	for (const page of pages) {
		ensure(snapshot[page].items.length <= 1, 'snapshot_page_limit:' + page);
		assert.equal(snapshot[page].collectionRevision, snapshot.resourceRevisions.find((row) => row.collection === page)?.revision);
	}

	assert.equal(snapshot.status.siteId, c.client.geo.m.geo!.sites[0]!.id);
	ensure(!!snapshot.generatedAt && !!snapshot.eventCursor && !JSON.stringify(snapshot).includes(c.fixture.keyId), 'safe_snapshot_envelope');

	return [
		proof('scoped_pagination', { pageSize: 1, separateItems: true, reject: ['session', 'collection', 'membership_revision', 'malformed'] }),
		proof('consistent_snapshot', { pages, collectionRevisions: snapshot.resourceRevisions.length, pageSize: 1 }),
	];
}

async function checkedOperation(c: Context, reply: Reply<Dto['Operation']>) {
	assert.equal(reply.status, 202);

	const location = reply.headers.get('location');

	assert.equal(location, '/api/v1/operations/' + reply.value.id);
	await c.client.geo.operation(reply.value.id);
}

async function slowdown(c: Context, key: string, payload: string) {
	const m = c.client.geo.m;

	await control(m, 'fault', {
		route : 'A',
		fault : { kind: 'status', method: 'GET', path: '/' + m.sources[0]!.bucket + '/' + key, status: 503, errorCode: 'SlowDown', retryAfter: '15' },
	});

	try {
		const fallback = await c.client.geo.s3(0, c.fixture.pair, c.fixture.name, key);

		assert.equal(fallback.status, 200, 'read uses the healthy confirmed replica under SlowDown');
		ensure((await fallback.text()) === payload, 'slowdown_fallback_payload');

		const nativeEvents = (await control(m, 'events', { route: 'A' })) as { event: string; status?: number; code?: string }[];

		ensure(
			nativeEvents.some((entry) => entry.event === 'controlled_xml_error' && entry.status === 503 && entry.code === 'SlowDown'),
			'native_slowdown_dispatched',
		);

		let observed: { status: number; mode?: string; nativeStatus?: number | null; code?: string | null; scope?: string; hasRetry?: boolean } | undefined;

		await waitFor(
			async () => {
				const { status, value } = await c.client.api<Dto['Source']>(0, '/sources/' + c.fixture.sources[0], { session: c.reader });
				const limited = value?.backpressure;

				observed = {
					status,
					mode         : limited?.mode,
					nativeStatus : limited?.lastHttpStatus,
					code         : limited?.lastErrorCode,
					scope        : limited?.scope,
					hasRetry     : typeof limited?.retryNotBefore === 'string',
				};

				return (
					status === 200 &&
					limited?.mode === 'limited' &&
					limited.lastHttpStatus === 503 &&
					limited.lastErrorCode === 'SlowDown' &&
					limited.scope === 'site' &&
					typeof limited.retryNotBefore === 'string'
				);
			},
			'P14 SlowDown status backed by native response',
			7000,
		).catch(() => {
			throw new Error('P14_HTTP:slowdown_projection:' + JSON.stringify(observed));
		});

		return proof('observed_slowdown', {
			clientGet        : fallback.status,
			classification   : 'SlowDown',
			nativeHttpStatus : 503,
			retryNotBefore   : true,
			proxyWitness     : true,
		});
	} finally {
		await control(m, 'fault/clear', { route: 'A' });
	}
}

export async function detachAndPreserve(c: Context) {
	const key = 'p14-bytes-' + crypto.randomUUID(),
		payload = 'P14 native bytes ' + crypto.randomUUID(),
		site = 0;
	const testObject = await c.client.geo.s3(site, c.fixture.pair, c.fixture.name, key, 'PUT', payload, '', { 'x-amz-meta-p14': 'as-is' });

	assert.equal(testObject.status, 200);
	await testObject.arrayBuffer();
	await c.client.geo.replicated(c.fixture.bucket, key);

	const ranged = await c.client.geo.s3(site, c.fixture.pair, c.fixture.name, key, 'GET', undefined, '', { range: 'bytes=4-9' });

	assert.equal(ranged.status, 206, 'healthy native GET keeps Range semantics');
	assert.equal(ranged.headers.get('content-range'), 'bytes 4-9/' + payload.length);
	assert.equal(await ranged.text(), payload.slice(4, 10));

	const pressure = await slowdown(c, key, payload);

	const bucketPath = '/buckets/' + c.fixture.bucket;
	const bindingPaths = c.fixture.sources.map((id) => bucketPath + '/sources/' + id);
	const [primary, secondary] = await Promise.all(bindingPaths.map((path) => c.client.api<Dto['SourceBinding']>(site, path, { session: c.admin })));
	const options = { session: c.admin, method: 'DELETE', json: {} } as const;

	ensure(primary && secondary, 'two_bindings');
	assert.equal((await c.client.api<ErrorReply>(site, bindingPaths[0]!, { ...options, revision: primary.value.revision })).status, 409);

	const detached = await c.client.api<Dto['Operation']>(site, bindingPaths[1]!, { ...options, revision: secondary.value.revision });

	await checkedOperation(c, detached);

	const current = await c.client.api<Dto['Bucket']>(site, bucketPath, { session: c.admin });

	assert.equal((await c.client.api(site, bucketPath, { ...options, revision: current.value.revision })).status, 204);
	assert.equal((await c.client.api(site, bucketPath, { session: c.reader })).status, 404);

	for (const source of [0, 1] as const) {
		const read = await native(c.client.geo.m, source, key);

		assert.equal(read.status, 200, 'native bytes preserved');
		assert.equal(read.headers.get('x-amz-meta-p14'), 'as-is');
		ensure((await read.text()) === payload, 'native_body_unchanged');
	}

	return [
		pressure,
		proof('primary_detach_and_native_bytes', {
			primaryDenied        : true,
			operationResolved    : true,
			logicalBucketRemoved : true,
			nativeCopiesExact    : 2,
			rangeHttpStatus      : ranged.status,
		}),
	];
}

export async function createPrivateKey(c: Context) {
	const idempotency = crypto.randomUUID();
	const json = {
		name        : 'P14 protected key',
		principalId : c.fixture.principal,
		grants      : [{ bucketId: c.fixture.bucket, mode: 'simple', access: 'read_only' }],
	};
	const options = { session: c.admin, method: 'POST', json, idempotency } as const;
	const result = await c.client.api<Dto['KeyCreated']>(0, '/keys', options, false);

	assert.equal(result.status, 201);
	ensure(result.value.sensitive && result.value.key.id, 'first_sensitive_key_receipt');
	PeerClient.remember(result.value);

	const replay = await c.client.api<Dto['Key']>(0, '/keys', options, false);

	assert.equal(replay.status, 200);
	assert.equal(replay.value.id, result.value.key.id);
	ensure(!Object.hasOwn(replay.value, 'sensitive') && !JSON.stringify(replay.value).includes(result.value.sensitive.secretAccessKey), 'safe_key_replay');

	return result.value.key.id;
}
