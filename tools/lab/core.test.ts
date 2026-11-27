import { describe, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { mkdtemp, mkdir, symlink, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { bytes, stream, faultSchedule } from './generator';
import { createManifest, hydraConfig } from './model';
import { assertOwnedLabels, assertProcessIdentity, safeRunPath } from './ownership';

describe('детерминированные fixtures', () => {
	test('поток независим от размера chunk и совпадает с независимым SHA-256', async () => {
		const expected = new Uint8Array(131079);

		for (let offset = 0; offset < expected.length; offset++) {
			const value = (42 + Math.imul(offset, 17) + Math.imul(Math.floor(offset / 256), 31)) >>> 0;
			expected[offset] = value & 255;
		}

		for (const chunk of [1, 65536]) {
			const hash = createHash('sha256');

			let total = 0;

			for await (const data of stream(42, expected.length, chunk)) {
				hash.update(data);
				total += data.length;
			}

			expect(total).toBe(expected.length);
			expect(hash.digest('hex')).toBe(createHash('sha256').update(expected).digest('hex'));
		}

		expect(bytes(42, 257, 4)).toEqual(expected.slice(257, 261));
		expect(faultSchedule(42)).toEqual(faultSchedule(42));
		expect(faultSchedule(42)).not.toEqual(faultSchedule(43));
	});

	test('установка/площадка стабильны, instance новый, бюджеты ограничены', () => {
		const manifest = createManifest('site', 42);
		const first = hydraConfig(manifest, 0);
		const second = hydraConfig(manifest, 0);

		expect(first.installationId).toBe(second.installationId);
		expect(first.siteId).toBe(second.siteId);
		expect(first.instanceId).not.toBe(second.instanceId);
		expect(first.limits.bodyMemoryBytes).toBe(64 * 1024 * 1024);
		expect(first.limits.maxClientRequests).toBe(32);
		expect(first.database.tlsRequired).toBe(true);
		expect(first.sources.tlsTrustProfiles.map((p) => p.endpointOrigin)).toEqual(manifest.sources.map((p) => p.origin));
		expect(() => createManifest('unknown-profile', 42)).toThrow('profile_unavailable');
	});
});

describe('проверка владения до мутации', () => {
	test('чужие label, PID/start time/executable отклоняются', () => {
		const run = crypto.randomUUID();

		expect(() => assertOwnedLabels({ 's3-hydra.lab.owner': 'foreign' }, run)).toThrow('ownership');
		expect(() => assertProcessIdentity({ pid: 10, startedAt: 'a', executable: 'a' }, { pid: 10, startedAt: 'b', executable: 'a' })).toThrow('ownership');
		expect(() => assertProcessIdentity({ pid: 10, startedAt: 'a', executable: 'a' }, { pid: 11, startedAt: 'a', executable: 'a' })).toThrow('ownership');
		expect(() => assertProcessIdentity({ pid: 10, startedAt: 'a', executable: 'a' }, { pid: 10, startedAt: 'a', executable: 'b' })).toThrow('ownership');
	});

	test('не удаляет внешний путь или junction/symlink', async () => {
		const base = await mkdtemp(join(tmpdir(), 'hydra-lab-test-'));
		const outside = await mkdtemp(join(tmpdir(), 'hydra-lab-foreign-'));
		const run = crypto.randomUUID();

		try {
			await mkdir(join(base, run));
			expect(await safeRunPath(base, run)).toBe(join(base, run));
			expect(safeRunPath(base, '..\\foreign')).rejects.toThrow('ownership');
			await symlink(outside, join(base, run, 'escape'), process.platform === 'win32' ? 'junction' : 'dir');
			expect(safeRunPath(base, run, true)).rejects.toThrow('ownership');
		} finally {
			await rm(join(base, run, 'escape'), { force: true });
			await rm(base, { recursive: true, force: true });
			await rm(outside, { recursive: true, force: true });
		}
	});
});
