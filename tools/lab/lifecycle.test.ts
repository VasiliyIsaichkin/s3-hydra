import { expect, test } from 'bun:test';

import { parseArgs } from './args';
import { compose, caddyConfig } from './fixtures';
import { createManifest } from './model';

test('runner отклоняет неготовый stage/profile и неизвестные опции', () => {
	expect(parseArgs(['test', '--stage', 'P04', '--profile', 'providers']).profile).toBe('providers');
	expect(() => parseArgs(['test', '--stage', 'P05', '--profile', 'providers'])).toThrow('profile_unavailable');
	expect(() => parseArgs(['up', '--profile', 'geo'])).toThrow('profile_unavailable');
	expect(() => parseArgs(['cleanup', '--apply'])).toThrow('owned_only_required');
	expect(() => parseArgs(['down', '--unknown'])).toThrow('argument_invalid');
	expect(parseArgs(['test', '--stage', 'P01', '--profile', 'site', '--seed', '42']).profile).toBe('site');
});

test('Compose имеет независимые volumes, бюджеты и только loopback ports; Caddy без автоматического trust', () => {
	const manifest = createManifest('site', 42);
	const fixture = compose(manifest);

	expect(fixture.services.pg.mem_limit).toBe('512m');
	expect(fixture.services.s3a.mem_limit).toBe('768m');
	expect(fixture.services.s3b.mem_limit).toBe('768m');
	expect(fixture.services.pg.volumes[0]).toEndWith(':/var/lib/postgresql');
	expect(fixture.services.s3a.volumes[0]).not.toBe(fixture.services.s3b.volumes[0]);

	for (const service of Object.values(fixture.services)) for (const port of service.ports) expect(port.host_ip).toBe('127.0.0.1');
	expect(JSON.stringify(fixture)).not.toContain('POSTGRES_PASSWORD"');
	expect(caddyConfig(manifest).admin.disabled).toBe(true);
	expect((caddyConfig(manifest).admin as { config?: { persist: boolean } }).config?.persist).toBe(false);
	expect(Object.values(caddyConfig(manifest).apps.http.servers).every((server) => server.automatic_https.disable)).toBe(true);
});
