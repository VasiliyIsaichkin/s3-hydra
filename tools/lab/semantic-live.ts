import { strict as assert } from 'node:assert';
import { createHash } from 'node:crypto';

import { native } from './oracle';
import { control } from './resources';
import type { Manifest } from './model';

export async function semanticLive(manifest: Manifest, ca: string) {
	const base = `${manifest.sources[0].origin}/${manifest.sources[0].bucket}`;
	const key = `p01-semantic-${manifest.runId}`;
	const url = `${base}/${key}`;
	const modes: string[] = [];
	const arm = (fault: Record<string, unknown>) => control(manifest, 'fault', { route: 'A', fault });

	assert.equal((await native(url, ca, { method: 'PUT', body: 'baseline' })).status, 200);
	assert.equal((await native(`${base}/${key}-later`, ca, { method: 'DELETE' })).status, 204);
	await arm({ kind: 'delay', delayMs: 75 });

	const start = performance.now();

	assert.equal((await native(url, ca)).body, 'baseline');
	assert(performance.now() - start >= 65, 'delay_not_observed');
	modes.push('delay75ms');

	for (const status of [403, 429, 503]) {
		await arm({ kind: 'status', status });
		assert.equal((await native(url, ca)).status, status);
		modes.push(String(status));
	}

	await arm({ kind: 'reset', method: 'PUT' });

	const reset = await native(url, ca, { method: 'PUT', body: 'reset-before-commit' }).catch(() => undefined);

	assert(!reset || reset.status >= 500, 'reset_not_observed');
	modes.push('reset');

	const condition = await native(url, ca, { method: 'PUT', body: 'rejected', headers: { 'if-match': '"wrong"' } });

	assert.equal(condition.status, 412);
	await arm({ kind: 'ignored-condition' });
	assert.equal((await native(url, ca, { method: 'PUT', body: 'ignored', headers: { 'if-match': '"wrong"' } })).status, 200);
	assert.equal((await native(url, ca)).body, 'ignored');
	modes.push('ignored-condition');

	const listed = (await native(base + '?list-type=2', ca)).body;

	assert.equal((await native(`${base}/${key}-later`, ca, { method: 'PUT', body: 'later' })).status, 200);
	await arm({ kind: 'stale-list' });
	assert.equal((await native(base + '?list-type=2', ca)).body, listed);
	assert((await native(base + '?list-type=2', ca)).body.includes(`${key}-later`), 'fresh_list_missing_key');
	modes.push('stale-list');
	await arm({ kind: 'corrupt-response' });
	assert.notEqual((await native(url, ca)).sha256, createHash('sha256').update('ignored').digest('hex'));
	modes.push('corrupt-response');
	await arm({ kind: 'lost-response-after-commit', method: 'PUT' });

	const callId = crypto.randomUUID();
	const lost = await native(url, ca, { method: 'PUT', body: 'native-committed', headers: { 'x-hydra-lab-call': callId } }).catch(() => undefined);
	const events = (await control(manifest, 'events', { route: 'A' })) as SemanticProxyEvents;
	const observed = events.filter((event) => event.callId === callId);
	const incoming = observed.filter((event) => event.event === 'request_received');
	const commits = observed.filter((event) => event.event === 'backend_response_completed' && event.status === 200);

	assert(!lost || lost.status >= 500, `lost_reply_not_observed: ${JSON.stringify({ status: lost?.status, callId, incoming, commits })}`);
	assert.equal(incoming.length, 1);
	assert.equal(commits.length, 1);
	assert.equal((await native(url, ca)).body, 'native-committed');
	modes.push('lost-response-after-commit');

	for (const object of [url, `${base}/${key}-later`]) assert.equal((await native(object, ca, { method: 'DELETE' })).status, 204);
	return {
		modes,
		rawNativeCommitVerified : true,
		temporaryKeysRemoved    : true,
		callId,
		incomingRequests : incoming.length,
		backendCommits   : commits.length,
		events           : await control(manifest, 'events', { route: 'A' }),
	};
}

type SemanticProxyEvents = { event: string; callId?: string; frontendRequestId?: string; status?: number }[];
