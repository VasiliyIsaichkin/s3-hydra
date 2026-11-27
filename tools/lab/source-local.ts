import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { databaseEnvironment } from './database';
import { secrets } from './fixtures';
import { root } from './model';
import { readManifest } from './system';

const m = await readManifest();
const all = process.argv.includes('--all');
const args = ['cargo', 'test', '--locked', ...(all ? ['--no-fail-fast'] : ['--test', 's04_sources']), '--', '--nocapture', '--test-threads=1'];
const values = await secrets(m);
const child = Bun.spawn(args, {
	cwd : root,
	env : {
		...process.env,
		...(await databaseEnvironment(m)),
		HYDRA_S04_CONTROL       : `127.0.0.1:${m.ports.control}`,
		HYDRA_STATE_TOXIPROXY   : `http://127.0.0.1:${m.ports.toxiproxy}`,
		HYDRA_S04_TOKEN         : values.controlToken,
		HYDRA_STATE_TEST_CONFIG : join(m.directory, 'hydra-0.json'),
	},
	stdout      : 'pipe',
	stderr      : 'pipe',
	windowsHide : true,
	timeout     : 600000,
});
const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

await mkdir(join(root, '.local/results', m.runId), { recursive: true });

if (
	[values.pgPassword, values.runtimePassword, values.migrationPassword, values.controlToken, ...Object.values(values.keyring.keys)].some(
		(s) => s && (out + err).includes(s),
	)
)
	throw new Error('fixture_secret_leak');

await writeFile(
	join(root, '.local/results', m.runId, `${all ? 'M0-rust' : 'P04-local'}-${Date.now()}.txt`),
	args.join(' ') + '\n' + out + err + `\nexit=${code}\n`,
);

console.log(out + err);
process.exitCode = code;
