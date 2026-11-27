import { expect, test } from 'bun:test';

import { requiredResults } from './acceptance-gate';
import { parseArgs } from './args';
import { caddyConfig } from './fixtures';
import { createManifest, hydraConfig } from './model';
import { hasExited } from './shutdown';

test('hard-killed owned children are stopped even when Windows reports a null exit code', () => {
	expect(hasExited({ exitCode: null, signalCode: null })).toBe(false);
	expect(hasExited({ exitCode: 0, signalCode: null })).toBe(true);
	expect(hasExited({ exitCode: null, signalCode: 'SIGKILL' })).toBe(true);
});

test('P10 worker barriers and expanded benchmarks keep their budgets explicit', () => {
	const m = createManifest('site', 1010, 'minio', { instances: 2 });

	Object.assign(m.runtimeProfile, { workerLimit: 1 });
	expect(hydraConfig(m, 0).limits.repairConcurrency).toBe(1);

	const expanded = createManifest('site', 1010, 'minio', { instances: 4 });

	Object.assign(expanded.runtimeProfile, { expandedBudget: true });
	expect(hydraConfig(expanded, 0).limits.bodyMemoryBytes).toBe(67108864);
	expect(hydraConfig(expanded, 0).database.pool.foreground).toBe(4);
});

test('T10-BASE-01: P10 dispatch is explicit and accepts only owned local scopes', () => {
	const accepted = parseArgs(['test', '--stage', 'P10', '--profile', 'site', '--suite', 'acceptance', '--seed', '1010']);

	expect(accepted.stage).toBe('P10');
	expect(accepted.suite).toBe('acceptance');
	expect(parseArgs(['test', '--stage', 'P10', '--profile', 'pg-ha']).profile).toBe('pg-ha');

	for (const argv of [
		['test', '--stage', 'P10', '--profile', 'providers'],
		['test', '--stage', 'P09', '--profile', 'pg-ha'],
		['test', '--stage', 'P10', '--profile', 'pg-ha', '--suite', 'acceptance'],
		['test', '--stage', 'P10', '--profile', 'site', '--suite', 'acceptance', '--run-id', crypto.randomUUID()],
		['test', '--stage', 'P11', '--profile', 'site'],
	])
		expect(() => parseArgs(argv)).toThrow();
});

test('T10-BASE-01: instance options are exact and reject duplicate or unrelated scopes', () => {
	for (const instances of [1, 2, 4] as const) {
		const parsed = parseArgs(['up', '--profile', 'site', '--instances', String(instances)]);

		expect(parsed.instances).toBe(instances);
	}

	for (const argv of [
		['up', '--profile', 'site', '--instances', '3'],
		['up', '--profile', 'site', '--instances', '2.0'],
		['up', '--profile', 'site', '--instances', '02'],
		['up', '--profile', 'site', '--instances', '2', '--instances', '4'],
		['up', '--profile', 'smoke', '--instances', '2'],
		['test', '--stage', 'P04', '--profile', 'providers', '--instances', '2'],
		['test', '--stage', 'P10', '--profile', 'pg-ha', '--instances', '2'],
		['test', '--stage', 'P10', '--profile', 'site', '--suite', 'acceptance', '--instances', '4'],
	])
		expect(() => parseArgs(argv)).toThrow();
});

test('T10-BASE-01: canonical P10 registry expands all families before acceptance', async () => {
	const file = Bun.file(`${import.meta.dir}/../../docs/contracts/P10-acceptance-cases.json`);

	expect(await file.exists()).toBe(true);

	const registry = (await file.json()) as { phase: string; families: { id: string; target: string; test: string; variants: string[] }[] };

	expect(registry.phase).toBe('P10');
	expect(registry.families).toHaveLength(55);
	expect(new Set(registry.families.map((f) => f.id)).size).toBe(55);

	const ids = registry.families.flatMap((f) => f.variants.map((v) => `${f.id}:${v}`));

	expect(ids.length).toBeGreaterThan(150);
	expect(new Set(ids).size).toBe(ids.length);
	expect(registry.families.every((f) => f.target && f.test && f.variants.length)).toBe(true);

	expect(
		requiredResults(
			ids,
			ids.map((id) => ({ id, status: 'PASS' })),
		).every((r) => r.pass),
	).toBe(true);

	expect(
		requiredResults(
			ids,
			ids.slice(1).map((id) => ({ id, status: 'PASS' })),
		).every((r) => r.pass),
	).toBe(false);
});

test('T10-LB-01: N processes share a fixed aggregate budget instead of multiplying it', () => {
	for (const count of [1, 2, 4] as const) {
		const manifest = createManifest('site', 1010, 'minio', { instances: count });

		expect(manifest.ports.hydra).toHaveLength(count);

		const configs = manifest.ports.hydra.map((_, index) => hydraConfig(manifest, index));

		expect(configs.reduce((n, c) => n + c.limits.bodyMemoryBytes, 0)).toBe(134217728);
		expect(configs.reduce((n, c) => n + c.limits.maxClientRequests, 0)).toBe(64);
		expect(configs.reduce((n, c) => n + c.limits.repairConcurrency, 0)).toBe(4);
		expect(configs.reduce((n, c) => n + c.database.pool.foreground, 0)).toBe(8);
		expect(configs.reduce((n, c) => n + c.database.pool.background, 0)).toBe(4);
		expect(configs.reduce((n, c) => n + c.database.pool.management, 0)).toBe(4);
	}

	expect(createManifest('smoke', 42).ports.hydra).toHaveLength(1);
	expect(hydraConfig(createManifest('smoke', 42), 0).limits.bodyMemoryBytes).toBe(67108864);
	expect(() => createManifest('smoke', 42, 's3mock', { instances: 2 })).toThrow();
});

test('T10-LB-03: data LB uses bounded operations health while source proxies remain passive', () => {
	const manifest = createManifest('site', 1010);
	manifest.ports.control = 21000;

	const config = caddyConfig(manifest);
	const data = config.apps.http.servers.s3.routes[0].handle[0] as Record<string, any>;
	const source = config.apps.http.servers.sourceA.routes[0].handle[0] as Record<string, any>;

	expect(data.health_checks?.active?.uri).toBe('/ready-probe');
	expect(data.health_checks?.active?.upstream).toBe('127.0.0.1:21000');
	expect(data.load_balancing.retry_match).toEqual([{ method: ['GET', 'HEAD'] }]);
	expect(source.health_checks).toBeUndefined();
});

test('T10-LB-04: proxy transport errors use safe protocol responses without claiming rollback', () => {
	const servers = caddyConfig(createManifest('site', 1010)).apps.http.servers as Record<string, any>;
	const s3 = servers.s3.errors?.routes[0]?.handle[0];
	const management = servers.management.errors?.routes[0]?.handle[0];

	expect(s3?.status_code).toBe(503);
	expect(s3?.headers['Retry-After']).toEqual(['1']);
	expect(s3?.body).toContain('<Code>ServiceUnavailable</Code>');
	expect(s3?.body).not.toContain('not_accepted');
	expect(management?.headers['Content-Type']).toEqual(['application/json']);
});

test('T10-LB-04: response-loss fixture is opt-in and never adds a hop to normal measurements', () => {
	const m = createManifest('site', 1010);
	m.ports.hydra[0].s3 = 21001;
	m.ports.hydra[0].frontS3 = 21002;

	const normal = caddyConfig(m).apps.http.servers.s3.routes[0].handle[0].upstreams;

	expect(normal[0].dial).toBe('127.0.0.1:21001');
	m.runtimeProfile.frontFaults = true;

	const faults = caddyConfig(m).apps.http.servers.s3.routes[0].handle[0].upstreams;

	expect(faults[0].dial).toBe('127.0.0.1:21002');
	expect(Object.keys(hydraConfig(m, 0).listeners)).toEqual(['s3', 'management', 'peer', 'operations']);
});
