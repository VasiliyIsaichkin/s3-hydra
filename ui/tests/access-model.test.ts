import { expect, test } from 'bun:test';

import { grantWithMode, keyCreationSecret, keyState, utcExpiry } from '../src/views/access-model';
import type { components } from '../generated/management';

type Schema = components['schemas'];

const key: Schema['Key'] = {
	id          : '325a2809-dcdb-4153-8ba9-8b1f87265093',
	principalId : '6fa5356a-d879-46c7-890a-1f8d6a1a0580',
	name        : 'Fixture key',
	accessKeyId : 'HYDRAFIXTURE',
	state       : 'active',
	revision    : 'r1',
	grants      : [],
	expiresAt   : '2026-11-27T12:30:45.123456Z',
	createdAt   : '2026-11-27T11:00:00Z',
};

test('advanced grants preserve the exact operations of the selected simple profile', () => {
	const bucketId = 'f7a92182-3998-4272-96d8-c391c752538e';
	const read = grantWithMode({ bucketId, mode: 'simple', access: 'read_only' }, 'advanced');
	const write = grantWithMode({ bucketId, mode: 'simple', access: 'read_write' }, 'advanced');

	expect(read).toEqual({
		bucketId,
		mode       : 'advanced',
		operations : ['list_bucket', 'get_object', 'head_object', 'list_versions', 'get_version'],
	});

	expect(write.mode === 'advanced' && write.operations).toHaveLength(11);
});

test('an idempotent key replay never opens the one-time secret result', () => {
	const sensitive = { keyId: key.id, accessKeyId: key.accessKeyId, secretAccessKey: 'fixture-only' };

	expect(keyCreationSecret(201, { key, sensitive })).toEqual(sensitive);
	expect(keyCreationSecret(200, key)).toBeNull();
	expect(keyCreationSecret(200, { key, sensitive })).toBeNull();
});

test('key expiry is compared as UTC at the deadline and revoke takes precedence', () => {
	expect(utcExpiry('2026-11-27T12:30')).toBe('2026-11-27T12:30:00.000Z');
	expect(utcExpiry('')).toBeNull();
	expect(() => utcExpiry('2026-02-31T12:30')).toThrow();
	expect(keyState(key, Date.parse('2026-11-27T12:30:45.122Z'))).toBe('active');
	expect(keyState(key, Date.parse('2026-11-27T12:30:45.124Z'))).toBe('expired');
	expect(keyState({ ...key, state: 'revoked' }, Date.now())).toBe('revoked');
});
