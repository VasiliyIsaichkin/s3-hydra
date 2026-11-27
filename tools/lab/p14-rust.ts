import { join } from 'node:path';
import { relative } from 'node:path';

import { requiredResults, testCases, type CaseResult } from './acceptance-gate';
import { databaseEnvironment } from './database';
import { secrets } from './fixtures';
import { root, type Manifest } from './model';
import { recordCommand, sha256 } from './p14-proof';
import { rustId, type Target } from './p14-results';
import { docker } from './system';

type Compiled = Target & { executable: string; sha256: string; available: string[] };

export async function compileP14(directory: string, targets: Target[]) {
	const result = await recordCommand(directory, 'rust-compile.txt', [
		'cargo',
		'test',
		'-j2',
		'--locked',
		...targets.flatMap((row) => ['--test', row.target]),
		'--no-run',
		'--message-format=json',
	]);

	if (result.exit !== 0) throw new Error('P14_rust_compile_failed');

	const artifacts = result.out
		.split(/\r?\n/)
		.filter((line) => line.startsWith('{'))
		.map(
			(line) =>
				JSON.parse(line) as {
					reason?     : string;
					executable? : string;
					target?     : { name?: string; kind?: string[] };
				},
		);
	const compiled: Compiled[] = [];

	for (const row of targets) {
		const artifact = artifacts.filter(
			(entry) => entry.reason === 'compiler-artifact' && entry.target?.name === row.target && entry.target.kind?.includes('test'),
		);
		const executable = artifact[0]?.executable;

		if (artifact.length !== 1 || !executable || !/^target[\\/]debug[\\/]deps[\\/][A-Za-z0-9_-]+\.exe$/i.test(relative(root, executable)))
			throw new Error('P14_compiled_test_artifact_missing:' + row.target);

		const listing = await recordCommand(directory, `${row.target}-list.txt`, [executable, '--list']);
		const available = [...listing.out.matchAll(/^([\w:]+): test\r?$/gm)].map((match) => match[1]!);

		if (
			listing.exit !== 0 ||
			row.required.some((id) => !available.includes(id)) ||
			(row.target.startsWith('s14_') && available.length !== row.required.length) ||
			new Set(available).size !== available.length
		)
			throw new Error('P14_compiled_test_id_mismatch:' + row.target);

		compiled.push({ ...row, executable, sha256: await sha256(executable), available });
	}

	return compiled;
}

export async function unitDatabase(m: Manifest, site: 0 | 1, name: 'hydra_p14_unit' | 'hydra_p14_upgrade') {
	if (m.profile !== 'geo' || !m.geo) throw new Error('P14_geo_required');

	const container = `${m.project}-${m.geo.sites[site].containerRole}`;
	const query = (db: string, sql: string) =>
		docker(['exec', container, 'psql', '-X', '-q', '-A', '-t', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', db, '-c', sql]);

	await query('postgres', `CREATE DATABASE ${name} OWNER hydra_migration`);
	await query(name, 'CREATE SCHEMA hydra AUTHORIZATION hydra_migration; CREATE EXTENSION IF NOT EXISTS pg_stat_statements');

	const env = await databaseEnvironment(m, site === 0 ? 0 : 2);

	for (const key of ['HYDRA_LAB_PG_DSN', 'HYDRA_LAB_MIGRATION_DSN']) env[key] = env[key]!.replace('dbname=hydra_lab ', `dbname=${name} `);

	return { env, sql: (sql: string) => query(name, sql) };
}

export async function runP14Rust(
	m         : Manifest,
	directory : string,
	compiled  : Compiled[],
	isolated? : Awaited<ReturnType<typeof unitDatabase>>,
	peer?     : Awaited<ReturnType<typeof unitDatabase>>,
) {
	const s = await secrets(m);
	const environment: NodeJS.ProcessEnv = isolated?.env ?? (await databaseEnvironment(m));
	const evidence: CaseResult[] = [];

	for (const test of compiled.filter((row) => row.profile === m.profile)) {
		console.log(JSON.stringify({ P14: 'rust', target: test.target }));

		const result = await recordCommand(
			directory,
			`${test.target}-tests.txt`,
			[test.executable, '--nocapture', '--test-threads=1', '--exact', ...test.required],
			{
				env: {
					...environment,
					RUST_MIN_STACK           : '8388608',
					HYDRA_STATE_TEST_CONFIG  : join(m.directory, m.geo ? 'migration.json' : 'hydra-0.json'),
					HYDRA_STATE_TOXIPROXY    : `http://127.0.0.1:${m.ports.toxiproxy}`,
					HYDRA_DATA_TEST_MANIFEST : join(m.directory, 'manifest.json'),
					HYDRA_DATA_OWNED_RESET   : '1',
					HYDRA_S04_CONTROL        : `127.0.0.1:${m.ports.control}`,
					HYDRA_S04_TOKEN          : s.controlToken,
					HYDRA_DATA_SOURCE_ACCESS : s.s3Access,
					HYDRA_DATA_SOURCE_SECRET : s.s3Secret,
					...(peer
						? {
								HYDRA_P13_PEER_PG_DSN        : peer.env.HYDRA_LAB_PG_DSN,
								HYDRA_P13_PEER_MIGRATION_DSN : peer.env.HYDRA_LAB_MIGRATION_DSN,
							}
						: {}),
				},
				canaries : [s.pgPassword, s.runtimePassword, s.migrationPassword, s.controlToken, s.s3Access, s.s3Secret, ...Object.values(s.keyring.keys)],
				timeout  : 900000,
			},
		);

		const tests = requiredResults(test.required, testCases(result.out));

		if (tests.length !== test.required.length) throw new Error('P14_unexpected_rust_test_result:' + test.target);
		if ((result.exit === 0) !== tests.every((row) => row.pass)) throw new Error('P14_inconsistent_rust_exit:' + test.target);

		evidence.push(
			...tests.map((row) => ({
				id      : rustId(test.target, row.id),
				pass    : row.pass,
				details : { outcome: row.details, rawFile: result.file, rawSha256: result.sha256, exit: result.exit, executableSha256: test.sha256 },
			})),
		);
	}

	return evidence;
}
