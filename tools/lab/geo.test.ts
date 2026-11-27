import { expect, test } from 'bun:test';

import { parseArgs } from './args';
import { compose, caddyConfig } from './fixtures';
import { createManifest, hydraConfig } from './model';

test('P12 acceptance owns a fresh geo run and rejects unsafe reuse', () => {
	expect(parseArgs(['test', '--stage', 'P12', '--profile', 'geo', '--suite', 'acceptance', '--seed', '1212'])).toMatchObject({
		stage   : 'P12',
		profile : 'geo',
		suite   : 'acceptance',
		seed    : 1212,
	});

	for (const args of [
		['test', '--stage', 'P12', '--profile', 'site', '--suite', 'acceptance'],
		['test', '--stage', 'P12', '--profile', 'geo', '--suite', 'acceptance', '--run-id', crypto.randomUUID()],
		['test', '--stage', 'P12', '--profile', 'geo', '--suite', 'acceptance', '--fixture', 's3mock'],
	])
		expect(() => parseArgs(args)).toThrow('acceptance_scope_invalid');
});

test('P11 acceptance only owns fresh geo; explicit run reuse is rejected', () => {
	expect(parseArgs(['test', '--stage', 'P11', '--profile', 'geo', '--suite', 'acceptance', '--seed', '1111'])).toMatchObject({
		stage   : 'P11',
		profile : 'geo',
		suite   : 'acceptance',
		seed    : 1111,
	});

	expect(() => parseArgs(['test', '--stage', 'P11', '--profile', 'geo', '--suite', 'acceptance', '--run-id', crypto.randomUUID()])).toThrow(
		'acceptance_scope_invalid',
	);

	expect(() => parseArgs(['test', '--stage', 'P11', '--profile', 'site', '--suite', 'acceptance'])).toThrow('acceptance_scope_invalid');
});

test('geo has two independent PG, two shared S3 and two instances per site', () => {
	const m = createManifest('geo', 1111, 'minio');

	let next = 19000;

	for (const [key, value] of Object.entries(m.ports)) if (typeof value === 'number') (m.ports as Record<string, unknown>)[key] = next++;
	for (const ports of m.ports.hydra) for (const key of Object.keys(ports)) (ports as Record<string, number>)[key] = next++;
	m.sources[0].origin = 'https://localhost:19443';
	m.sources[1].origin = 'https://localhost:19444';

	expect(m.schemaVersion).toBe(2);
	expect(m.ports.hydra).toHaveLength(4);
	expect(m.geo?.sites[0].id).not.toBe(m.geo?.sites[1].id);

	const a = hydraConfig(m, 0),
		b = hydraConfig(m, 2);

	expect(a.siteId).not.toBe(b.siteId);
	expect(a.installationId).toBe(b.installationId);
	expect(a.sources).toEqual(b.sources);
	expect(a.replication.enabled).toBe(true);
	expect(b.replication.initialPrimarySiteId).toBe(a.siteId);
	expect(a.limits.bodyMemoryBytes).toBe(67108864);
	expect(b.limits.bodyMemoryBytes).toBe(67108864);

	const c = compose(m);

	expect(Object.keys(c.services).sort()).toEqual(['pg', 's3a', 's3b', 'siteTwo']);
	expect(c.services.pg.volumes[0]).not.toBe(c.services.siteTwo!.volumes[0]);

	const edge = caddyConfig(m).apps.http.servers;

	expect(edge.managementTwo).toBeDefined();
	expect(edge.s3Two).toBeDefined();
});
