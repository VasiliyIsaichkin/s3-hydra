import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { secrets } from './fixtures';
import { binaries, hydraConfig, type Manifest } from './model';
import { command, docker } from './system';

export async function prepareDatabase(manifest: Manifest, site = 0): Promise<void> {
	const value = await secrets(manifest);
	value.migrationPassword ??= Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64url');
	value.runtimePassword ??= Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64url');

	await writeFile(join(manifest.directory, 'private/secrets.json'), JSON.stringify(value), { mode: 0o600 });

	if (![value.migrationPassword, value.runtimePassword].every((v) => /^[A-Za-z0-9_-]{43}$/.test(v))) throw new Error('fixture_password_format');

	// Only the owned local fixture; secrets use stdin, never argv or public files.
	const role = manifest.geo?.sites[site]?.containerRole ?? 'pg';

	if (site !== 0 && (!manifest.geo || site !== 1)) throw new Error('database_site_invalid');

	await docker(['exec', '-i', `${manifest.project}-${role}`, 'psql', '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', 'hydra_lab'], {
		input: `
SET log_statement='none'; SET log_min_error_statement='panic'; SET log_min_messages='panic';
ALTER SYSTEM RESET synchronous_standby_names;
SELECT pg_reload_conf();
DO $$ BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='hydra_migration') THEN CREATE ROLE hydra_migration LOGIN; END IF;
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='hydra_runtime') THEN CREATE ROLE hydra_runtime LOGIN; END IF;
END $$;
ALTER ROLE hydra_migration NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '${value.migrationPassword}';
ALTER ROLE hydra_runtime NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '${value.runtimePassword}';
REVOKE ALL ON DATABASE hydra_lab FROM PUBLIC;
GRANT CONNECT ON DATABASE hydra_lab TO hydra_migration,hydra_runtime;
GRANT CREATE ON DATABASE hydra_lab TO hydra_migration;
GRANT TEMPORARY ON DATABASE hydra_lab TO hydra_migration;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA IF NOT EXISTS hydra AUTHORIZATION hydra_migration;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
`,
	});
}

export async function databaseEnvironment(manifest: Manifest, index = 0): Promise<NodeJS.ProcessEnv> {
	const value = await secrets(manifest);

	if (!value.runtimePassword || !value.migrationPassword) throw new Error('fixture_roles_missing');

	const dsn = (role: string, password: string) =>
		`host=localhost port=${manifest.geo && index >= 2 ? manifest.ports.tcpPgTwo : manifest.ports.tcpPg} user=${role} dbname=hydra_lab password=${password} sslmode=require`;

	return {
		HYDRA_LAB_PG_DSN        : dsn('hydra_runtime', value.runtimePassword),
		HYDRA_LAB_MIGRATION_DSN : dsn('hydra_migration', value.migrationPassword),
		HYDRA_LAB_KEYRING       : JSON.stringify(value.keyring),
	};
}

export async function migrateDatabase(manifest: Manifest, binary = binaries.hydra, index = 0): Promise<void> {
	const file = join(manifest.directory, index === 0 ? 'migration.json' : `migration-${index}.json`);

	await writeFile(file, JSON.stringify(hydraConfig(manifest, index), null, 2));
	await command([binary, 'migrate', '--config', file], { env: await databaseEnvironment(manifest, index) });
}

if (import.meta.main) {
	const { readManifest } = await import('./system');

	await prepareDatabase(await readManifest());
}
