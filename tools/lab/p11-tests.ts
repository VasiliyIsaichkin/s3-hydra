import { createHash } from 'node:crypto';
import { join } from 'node:path';

import { testCases } from './acceptance-gate';
import { databaseEnvironment, migrateDatabase } from './database';
import { secrets } from './fixtures';
import { binaries, root, type Manifest } from './model';
import { control } from './resources';
import { assertSecretOutputAbsent } from './secret-output';
import { command, docker } from './system';
import { codeSnapshot } from './test-guard';

/** Isolated logical DB in the owned cluster; never reset either site's database. */
export async function peerUnit(
	m       : Manifest,
	target  : 's11_replication' | 's12_autonomy' | 's13_recovery' = 's11_replication',
	filter? : string,
	options : { ignored?: boolean; filters?: string[] } = {},
) {
	if (!m.geo) throw new Error('geo_required');
	await control(m, 'stop-all');

	const label = target === 's13_recovery' ? 'P13' : target === 's12_autonomy' ? 'P12' : 'P11';
	const artifact = `${label}-unit-${Date.now()}`;
	const unitDatabase = target === 's13_recovery' ? 'hydra_p13_unit' : target === 's12_autonomy' ? 'hydra_p12_unit' : 'hydra_p11_unit';

	const pg = `${m.project}-${m.geo.sites[0].containerRole}`;
	const admin = (database: string, sql: string) =>
		docker(['exec', pg, 'psql', '-X', '-q', '-A', '-t', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', database, '-c', sql]);

	if ((await admin('postgres', `SELECT 1 FROM pg_database WHERE datname='${unitDatabase}'`)).trim() !== '1') {
		await admin('postgres', `CREATE DATABASE ${unitDatabase} OWNER hydra_migration`);
		await admin(unitDatabase, 'CREATE SCHEMA hydra AUTHORIZATION hydra_migration');
	}

	const env = await databaseEnvironment(m);

	for (const key of ['HYDRA_LAB_PG_DSN', 'HYDRA_LAB_MIGRATION_DSN']) env[key] = env[key]!.replace('dbname=hydra_lab ', `dbname=${unitDatabase} `);

	const before = await codeSnapshot(),
		s = await secrets(m);

	if (target === 's13_recovery') {
		await admin(unitDatabase, 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements');

		const peerDatabase = 'hydra_p13_unit_peer',
			peerPg = `${m.project}-${m.geo.sites[1].containerRole}`;
		const peerAdmin = (db: string, sql: string) =>
			docker(['exec', peerPg, 'psql', '-X', '-q', '-A', '-t', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', db, '-c', sql]);

		if ((await peerAdmin('postgres', `SELECT 1 FROM pg_database WHERE datname='${peerDatabase}'`)).trim() !== '1') {
			await peerAdmin('postgres', `CREATE DATABASE ${peerDatabase} OWNER hydra_migration`);
			await peerAdmin(peerDatabase, 'CREATE SCHEMA hydra AUTHORIZATION hydra_migration');
		}

		const peerEnv = await databaseEnvironment(m, 2);
		env.HYDRA_P13_PEER_PG_DSN = peerEnv.HYDRA_LAB_PG_DSN!.replace('dbname=hydra_lab ', `dbname=${peerDatabase} `);
		env.HYDRA_P13_PEER_MIGRATION_DSN = peerEnv.HYDRA_LAB_MIGRATION_DSN!.replace('dbname=hydra_lab ', `dbname=${peerDatabase} `);
		env.HYDRA_S04_CONTROL = `127.0.0.1:${m.ports.control}`;
		env.HYDRA_S04_TOKEN = s.controlToken;

		env.HYDRA_P13_NATIVE_FIXTURE = JSON.stringify({
			runId    : m.runId,
			endpoint : m.sources[0]!.origin,
			caPath   : join(m.directory, 'private/ca.crt'),
			access   : s.s3Access,
			secret   : s.s3Secret,
		});

		const oracle = createHash('sha256');

		for (let i = 0; i < 100000; i++) oracle.update(`stream-${i.toString().padStart(6, '0')}|${i + 1}\n`);
		env.HYDRA_P13_METADATA_ORACLE_SHA256 = oracle.digest('hex');
	}

	const child = Bun.spawn(
		[
			'cargo',
			'test',
			'-j2',
			'--locked',
			'--test',
			target,
			...(filter ? [filter] : []),
			'--',
			...(options.filters ?? []),
			...(options.ignored ? ['--ignored'] : []),
			'--nocapture',
			'--test-threads=1',
		],
		{
			cwd : root,
			env : {
				...process.env,
				...env,
				RUST_MIN_STACK          : '8388608',
				HYDRA_STATE_TEST_CONFIG : join(m.directory, 'migration.json'),
				HYDRA_STATE_TOXIPROXY   : `http://127.0.0.1:${m.ports.toxiproxy}`,
			},
			stdout      : 'pipe',
			stderr      : 'pipe',
			windowsHide : true,
			timeout     : target === 's13_recovery' ? 900000 : 600000,
		},
	);
	const [out, err, exit] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
	const raw = out + '\n' + err;

	assertSecretOutputAbsent(raw, [
		s.pgPassword,
		s.runtimePassword!,
		s.migrationPassword!,
		s.controlToken,
		s.s3Access,
		s.s3Secret,
		...Object.values(s.keyring.keys),
	]);

	const path = join(root, '.local/results', m.runId, `${artifact}.txt`);

	await Bun.write(path, raw);

	const cases = [...raw.matchAll(/P1[12]_CASE (\{[^\r\n]+\})/g)].map((match) => JSON.parse(match[1]) as { id: string; pass: boolean });
	const result = {
		exit,
		raw   : `${artifact}.txt`,
		tests : testCases(out),
		cases,
		source : before.digest,
		stable : before.digest === (await codeSnapshot()).digest,
	};

	await Bun.write(join(root, '.local/results', m.runId, `${label}-unit.json`), JSON.stringify(result, null, 2));
	await Bun.write(join(root, '.local/results', m.runId, `${artifact}.json`), JSON.stringify(result, null, 2));

	if (exit !== 0 || !result.stable) throw new Error(`${label}_unit_failed`);
	await command(['cargo', 'build', '-j2', '--locked']);
	await migrateDatabase(m);
	await migrateDatabase(m, binaries.hydra, 2);

	for (let index = 0; index < 4; index++) await control(m, 'restart', { index });
	return result;
}
