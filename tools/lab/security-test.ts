import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { databaseEnvironment, migrateDatabase } from './database';
import { secrets } from './fixtures';
import { root, type Manifest } from './model';
import { assertResources } from './resources';
import { securityLive } from './security-live';
import { readManifest, docker } from './system';

async function control(manifest: Manifest, mode: 'pause' | 'resume') {
	const value = await secrets(manifest);

	for (let index = 0; index < manifest.ports.hydra.length; index++) {
		const response = await fetch(`http://127.0.0.1:${manifest.ports.control}/${mode === 'pause' ? 'stop' : 'restart'}`, {
			method  : 'POST',
			headers : { authorization: `Bearer ${value.controlToken}`, 'content-type': 'application/json' },
			body    : JSON.stringify({ index }),
		});

		if (!response.ok) throw new Error('hydra_control_failed');
	}
}

async function rust(manifest: Manifest, all: boolean) {
	const args = ['cargo', 'test', '--locked', ...(all ? [] : ['--test', 's03_security']), '--', '--nocapture', '--test-threads=1'];
	const child = Bun.spawn(args, {
		cwd : root,
		env : {
			...process.env,
			...(await databaseEnvironment(manifest)),
			HYDRA_STATE_TEST_CONFIG : join(manifest.directory, 'hydra-0.json'),
			HYDRA_STATE_TOXIPROXY   : `http://127.0.0.1:${manifest.ports.toxiproxy}`,
		},
		stdout      : 'pipe',
		stderr      : 'pipe',
		windowsHide : true,
		timeout     : 240000,
	});
	const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
	const values = await secrets(manifest);

	for (const value of [values.pgPassword, values.migrationPassword, values.runtimePassword, values.controlToken, ...Object.values(values.keyring.keys)])
		if (value && (out + err).includes(value)) throw new Error('secret_leak_detected');

	const directory = join(root, '.local/results', manifest.runId);

	await mkdir(directory, { recursive: true });

	const file = `P03-rust-${Date.now()}.txt`;

	await writeFile(join(directory, file), `${args.join(' ')}\n${out}\n${err}\nexit=${code}\n`);
	console.log(out + err);

	if (code !== 0) throw new Error(`rust_tests_failed: ${file}`);
	return file;
}

export async function securityChecks(manifest: Manifest) {
	if (manifest.profile !== 'site') throw new Error('P03_requires_two_instance_site_profile');
	await assertResources(manifest);
	await control(manifest, 'pause');

	let raw: string;

	try {
		raw = await rust(manifest, true);

		// Only this owned disposable fixture: API bootstrap needs an empty account DB.
		await docker(['exec', '-i', `${manifest.project}-pg`, 'psql', '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', 'hydra_lab'], {
			input: 'DROP SCHEMA hydra CASCADE;',
		});

		await migrateDatabase(manifest);
	} finally {
		await control(manifest, 'resume');
	}

	const live = await securityLive(manifest);
	const result = { ...live, raw, fixtureResetBetweenRustAndHttp: true };

	await writeFile(join(root, '.local/results', manifest.runId, 'P03.json'), JSON.stringify(result, null, 2) + '\n');

	return result;
}

if (import.meta.main) {
	try {
		const manifest = await readManifest();
		const mode = process.argv[2];

		if (mode === 'pause' || mode === 'resume') await control(manifest, mode);
		else if (mode === 'rust') await rust(manifest, false);
		else await securityChecks(manifest);
	} catch (error) {
		console.error(error instanceof Error ? error.message : 'security_failed');
		process.exitCode = 1;
	}
}
