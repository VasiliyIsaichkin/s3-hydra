import assert from 'node:assert/strict';

import { createUser, ensure, type Dto, type Session } from './p14-client';
import { createPrivateKey, type Context } from './p14-http-management';
import { type Feed, managementUpstream, stream } from './p14-stream';
import { control } from './resources';
import { waitFor } from './system';
import type { CaseResult } from './acceptance-gate';

const proof = (id: string, details: unknown): CaseResult => ({ id: 'HTTP:' + id, pass: true, details });
const publicBucket = (event: Dto['EventEnvelope']) => event.kind === 'invalidation' && event.resourceType === 'bucket';
const restricted = ['principal', 'key', 'credential', 'user', 'audit'];

async function readResync(feed: Feed) {
	const first = await feed.until((row) => row.kind === 'resync_required');

	ensure(first.kind === 'resync_required', 'resync_envelope');
	assert.equal(first.data.action, 'fetch_snapshot');
	assert.equal(await feed.frame(), undefined, 'resync closes stream');

	return first.data.reason;
}

export async function invalidAndForeign(c: Context) {
	const snapshot = await c.client.snapshot(0, c.admin);
	const path = '/events?cursor=' + encodeURIComponent(snapshot.eventCursor);
	const damaged = await c.client.api<Dto['Error']>(0, path, { session: c.admin, headers: { 'last-event-id': 'bad*cursor' } });
	const crossOrigin = await c.client.api<Dto['Error']>(0, path, { session: c.admin, origin: 'https://invalid.localhost' });

	assert.equal(damaged.status, 400, 'invalid Last-Event-ID takes priority');
	assert.equal(crossOrigin.status, 403, 'cross-site Origin rejected');
	ensure(!JSON.stringify(damaged.value).includes('bad*cursor'), 'no_cursor_echo');

	const foreign = await stream(c.client, 1, c.client.geo.sessions.get(1)!, snapshot.eventCursor);

	try {
		const reason = await readResync(foreign.feed);

		assert.equal(reason, 'wrong_site');

		return proof('invalid_and_wrong_site_cursors', { invalidPreferredHeader: damaged.status, foreignReason: reason, origin: crossOrigin.status });
	} finally {
		await foreign.feed.close();
	}
}

async function patchBucket(c: Context, name: string) {
	const path = '/buckets/' + c.fixture.bucket;
	const bucket = await c.client.api<Dto['Bucket']>(0, path, { session: c.admin });

	assert.equal(bucket.status, 200);

	const result = await c.client.api<Dto['Bucket']>(0, path, {
		method   : 'PATCH',
		session  : c.admin,
		revision : bucket.value.revision,
		json     : { displayName: name },
	});

	assert.equal(result.status, 200);
	assert.equal(result.value.displayName, name);

	const { value } = await c.client.api<Dto['BucketPage']>(0, '/buckets?pageSize=1', { session: c.admin });

	return value.collectionRevision;
}

function matchesRevision(event: Dto['EventEnvelope'], revision: string) {
	return event.kind === 'invalidation' && publicBucket(event) && (event.revision === revision || event.data.collectionRevision === revision);
}

async function survivingRoute(c: Context, expectedPort: number) {
	await waitFor(
		async () => {
			const response = await c.client.api<Dto['Status']>(0, '/status', { session: c.admin, origin: null });

			return response.status === 200 && managementUpstream(response.headers) === '127.0.0.1:' + expectedPort;
		},
		'P14 surviving management instance',
		10000,
	);
}

export async function failoverReplay(c: Context) {
	const snapshot = await c.client.snapshot(0, c.admin);
	const revision = await patchBucket(c, 'P14 committed before SSE open');
	const initial = await stream(c.client, 0, c.admin, snapshot.eventCursor);
	const manifest = c.client.geo.m;
	const first = manifest.ports.hydra.slice(0, 2).findIndex((row) => initial.upstream === '127.0.0.1:' + row.management);

	let stopped = false;

	try {
		ensure(first >= 0, 'actual_sse_upstream');

		const received = await initial.feed.until((event) => matchesRevision(event, revision));

		await control(manifest, 'stop', { index: first, hard: true });
		stopped = true;

		await survivingRoute(c, manifest.ports.hydra[1 - first]!.management);

		const next = await patchBucket(c, 'P14 committed on surviving instance');
		const resumed = await stream(c.client, 0, c.admin, 'invalid-query-cursor', received.eventId);

		try {
			ensure(resumed.upstream !== initial.upstream && resumed.upstream !== '', 'new_upstream_proved');
			await resumed.feed.until((event) => matchesRevision(event, next));

			return [
				proof('snapshot_to_replay', { commitBeforeOpen: true, frames: initial.feed.transcript }),
				proof('cross_instance_resume', {
					hardKill   : true,
					old        : initial.upstream,
					resumed    : resumed.upstream,
					precedence : 'Last-Event-ID',
					frames     : resumed.feed.transcript,
				}),
			];
		} finally {
			await resumed.feed.close();
		}
	} finally {
		await initial.feed.close();

		if (stopped) await control(manifest, 'restart', { index: first });
	}
}

export async function fullOnlyReplay(c: Context) {
	const [writer, reader] = await Promise.all([c.client.snapshot(0, c.admin), c.client.snapshot(0, c.reader)]);
	const key = await createPrivateKey(c);
	const revision = await patchBucket(c, 'P14 public replay barrier');
	const fullFeed = await stream(c.client, 0, c.admin, writer.eventCursor);

	try {
		const received = await fullFeed.feed.until((event) => event.kind === 'invalidation' && event.resourceType === 'key');

		ensure(received.kind === 'invalidation' && (received.resourceId === undefined || received.resourceId === key), 'authorized_key_ref');
	} finally {
		await fullFeed.feed.close();
	}

	const readerFeed = await stream(c.client, 0, c.reader, reader.eventCursor);

	try {
		await readerFeed.feed.until((event) => matchesRevision(event, revision), restricted);

		return proof('full_only_replay_filter', {
			fullAccessSeesKeyInvalidation : true,
			readerForbiddenTypes          : restricted,
			frameCount                    : readerFeed.feed.transcript.length,
		});
	} finally {
		await readerFeed.feed.close();
	}
}

async function assertAuthClosed(feed: Feed, forbidden: string[]) {
	for (let i = 0; i < 128; i++) {
		const frame = await feed.frame();

		if (!frame) return;
		if ('event' in frame) {
			ensure(!forbidden.includes(frame.event.resourceType), 'no_privileged_buffer_after_revocation');

			if (frame.event.kind === 'auth_changed' || frame.event.kind === 'resync_required') {
				assert.equal(await feed.frame(), undefined, 'auth change closes stream');

				return;
			}
		}
	}

	throw new Error('P14_HTTP:revoked_stream_remained_live');
}

async function oldSessionDenied(c: Context, session: Session, cursor: string) {
	const stale = await c.client.api<Dto['Error']>(0, '/events?cursor=' + encodeURIComponent(cursor), { session });

	assert.equal(stale.status, 401);
}

export async function roleChangeAndRevoke(c: Context) {
	const actor = await createUser(c.client, c.admin, 'full_access');
	const full = await c.client.login(0, actor.login, actor.password);
	const before = await c.client.snapshot(0, full);
	const opened = await stream(c.client, 0, full, before.eventCursor);

	try {
		const path = '/users/' + actor.user.id;
		const r = await c.client.api<Dto['User']>(0, path, {
			session  : c.admin,
			method   : 'PATCH',
			json     : { role: 'read_only' },
			revision : actor.user.revision,
		});

		assert.equal(r.status, 200);
		// Create the canary key after the role change commits. Frames already sent
		// before the commit may contain earlier, authorized user or audit notices.
		await createPrivateKey(c);
		await assertAuthClosed(opened.feed, ['key']);
		await oldSessionDenied(c, full, before.eventCursor);
	} finally {
		await opened.feed.close();
	}

	const reader = await c.client.login(0, actor.login, actor.password);
	const invalid = await stream(c.client, 0, reader, before.eventCursor);

	try {
		assert.equal(await readResync(invalid.feed), 'authorization_changed');
	} finally {
		await invalid.feed.close();
	}

	const snapshot = await c.client.snapshot(0, reader);
	const live = await stream(c.client, 0, reader, snapshot.eventCursor);

	try {
		const logout = await c.client.api(0, '/auth/logout', { session: reader, method: 'POST' });

		assert.equal(logout.status, 204);
		await assertAuthClosed(live.feed, restricted);
		await oldSessionDenied(c, reader, snapshot.eventCursor);

		return proof('role_change_and_revoke', { oldSessionUnauthorized: true, oldCursorResync: true, roleAndLogoutClose: true, noPrivilegedReplay: true });
	} finally {
		await live.feed.close();
	}
}

async function heartbeat(feed: Feed) {
	for (let i = 0; i < 128; i++) {
		const frame = await feed.frame();

		ensure(frame, 'heartbeat_feed_closed');

		if ('heartbeat' in frame) return;
	}

	throw new Error('P14_HTTP:heartbeat_missing');
}

async function cleanEof(feed: Feed) {
	for (let i = 0; i < 128; i++) if (!(await feed.frame())) return;
	throw new Error('P14_HTTP:drain_sse_not_closed');
}

export async function boundedDrain(c: Context) {
	const m = c.client.geo.m;
	const port = m.ports.hydra[0]!.management;
	const opened: Feed[] = [];
	const stopped = new Set<number>();

	try {
		await control(m, 'stop', { index: 1 });
		stopped.add(1);
		await survivingRoute(c, port);

		const snap = await c.client.snapshot(0, c.reader);

		for (let i = 0; i < 4; i++) {
			const { feed, upstream } = await stream(c.client, 0, c.reader, snap.eventCursor);

			opened.push(feed);
			assert.equal(upstream, '127.0.0.1:' + port);
		}

		const limit = await c.client.api<Dto['Error']>(0, '/events?cursor=' + encodeURIComponent(snap.eventCursor), { session: c.reader });

		assert.equal(limit.status, 429);
		ensure(/^\d+$/.test(limit.headers.get('retry-after') ?? ''), 'stream_limit_retry_after');
		await heartbeat(opened[0]!);

		const shutdown = control(m, 'stop', { index: 0 }).then(() => stopped.add(0));

		await Promise.all([shutdown, ...opened.map(cleanEof)]);

		return proof('stream_limit_heartbeat_and_drain', {
			siteInstanceStreams : 4,
			rejected            : limit.status,
			retryAfter          : true,
			heartbeat           : true,
			gracefulEof         : true,
		});
	} finally {
		await Promise.all(opened.map((feed) => feed.close()));

		for (const index of stopped) await control(m, 'restart', { index });
	}
}
