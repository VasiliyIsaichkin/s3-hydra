import { expect, test } from 'bun:test';

import { compose } from './fixtures';
import { createManifest, hydraConfig } from './model';

test('T10-PG-02: pg-ha has two owned PG volumes and a stable independent writer route', () => {
	const m = createManifest('pg-ha', 1011, 'minio');

	expect(m.profile).toBe('pg-ha');
	expect(m.ports.hydra).toHaveLength(2);
	expect(m.containers.some((c) => c.role === 'pg-standby')).toBe(true);
	expect(m.volumes.some((v) => v.role === 'pg-standby')).toBe(true);

	const services = compose(m).services as Record<string, any>;

	expect(services.standby.profiles).toEqual(['standby']);
	expect(services.standby.volumes[0]).toContain(`${m.project}-pg-standby:/var/lib/postgresql`);
	expect(services.standby.ports[0].host_ip).toBe('127.0.0.1');
	expect(services.pg.ports[0].host_ip).toBe('127.0.0.1');
	expect(hydraConfig(m, 0).database.pool.foreground).toBe(4);
	expect(() => createManifest('pg-ha', 1011, 'minio', { instances: 4 })).toThrow();
});
