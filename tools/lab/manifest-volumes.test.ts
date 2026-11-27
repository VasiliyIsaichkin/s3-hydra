import { test, expect } from 'bun:test';

import { manifestVolumesValid } from './manifest-volumes';
import { createManifest } from './model';

const roles = ['pg', 's3a', 's3b', 'tls', 'site-two-pg'];

test('P13 volume ledger preserves every retired PG generation and rejects foreign or S3 replacements', () => {
	const m = createManifest('geo', 1313, 'minio');

	expect(manifestVolumesValid(m, roles)).toBe(true);

	const change = (role: string, generation: number) => {
		const old = m.volumes.find((v) => v.role === role)!;
		old.role = `retired-${role}-${generation}`;

		m.volumes.push({ role, name: `${m.project}-${role}-g${generation}` });
	};

	m.schemaVersion = 3;

	change('site-two-pg', 1);
	expect(manifestVolumesValid(m, roles)).toBe(true);
	change('pg', 2);
	change('site-two-pg', 2);
	expect(manifestVolumesValid(m, roles)).toBe(true);

	for (const corrupt of [
		(v: typeof m) => {
			v.volumes.find((x) => x.role === 'pg')!.name = 'foreign-pg';
		},
		(v: typeof m) => {
			v.volumes.find((x) => x.role === 's3a')!.name += '-g1';
		},
		(v: typeof m) => {
			v.volumes = v.volumes.filter((x) => x.role !== 'retired-site-two-pg-1');
		},
		(v: typeof m) => {
			v.volumes.push({ ...v.volumes[0]! });
		},
		(v: typeof m) => {
			v.schemaVersion = 2;
		},
	]) {
		const copy = structuredClone(m);

		corrupt(copy);
		expect(manifestVolumesValid(copy, roles)).toBe(false);
	}
});
