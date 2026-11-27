import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdir, mkdtemp, realpath, rm } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';

const context = process.platform === 'win32' ? 'desktop-linux' : 'default';
const image = process.argv[2];
const expectedTag = process.argv[3];

if (!image || !expectedTag || !/^v[0-9][a-zA-Z0-9.-]*$/.test(expectedTag)) throw new Error('Usage: smoke IMAGE vVERSION');

const label = 'io.s3-hydra.release-smoke=' + randomUUID();
const suffix = label.slice(-12);
const network = 'hydra-smoke-' + suffix;
const database = 'hydra-smoke-pg-' + suffix;
const app = 'hydra-smoke-app-' + suffix;
const openssl = Bun.which('openssl');

if (!openssl) throw new Error('openssl is required for synthetic TLS fixtures');

async function execute(args: string[], timeout = 120_000) {
	const child = Bun.spawn(args, { stdout: 'pipe', stderr: 'pipe', signal: AbortSignal.timeout(timeout) });
	const [stdout, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

	return { output: stdout.trim(), diagnostics: stderr.trim(), code };
}

async function docker(args: string[], timeout?: number) {
	const result = await execute(['docker', '--context', context, ...args], timeout);

	const phase = ['migrate', 'bootstrap-admin', 'serve'].find((command) => args.includes(command));

	if (result.code !== 0) throw new Error('Docker ' + args[0] + (phase ? ' ' + phase : '') + ' failed: ' + result.diagnostics.slice(-600));

	return result.output;
}

async function createCertificates(path: string) {
	const ca = join(path, 'ca.crt');
	const caKey = join(path, 'ca.key');
	const pgKey = join(path, 'pg.key');
	const csr = join(path, 'pg.csr');
	const pg = join(path, 'pg.crt');
	const caConfig = join(path, 'ca.conf');
	const pgExtensions = join(path, 'pg-ext.conf');

	await Bun.write(
		caConfig,
		'[req]\ndistinguished_name=subject\n[subject]\n[ca_extensions]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n',
	);

	await Bun.write(pgExtensions, 'basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:pg\nextendedKeyUsage=serverAuth\n');

	for (const args of [
		[
			'req',
			'-x509',
			'-newkey',
			'rsa:2048',
			'-nodes',
			'-sha256',
			'-days',
			'1',
			'-subj',
			'/CN=Hydra Smoke CA',
			'-config',
			caConfig,
			'-extensions',
			'ca_extensions',
			'-keyout',
			caKey,
			'-out',
			ca,
		],
		['req', '-config', caConfig, '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=pg', '-keyout', pgKey, '-out', csr],
		['x509', '-req', '-in', csr, '-CA', ca, '-CAkey', caKey, '-set_serial', '1', '-days', '1', '-sha256', '-extfile', pgExtensions, '-out', pg],
		['verify', '-CAfile', ca, '-verify_hostname', 'pg', pg],
	]) {
		const result = await execute([openssl!, ...args]);

		assert.equal(result.code, 0, 'fixture X.509 generation');
	}
}

async function eventually(description: string, check: () => Promise<boolean>) {
	const deadline = Date.now() + 60_000;

	do {
		if (await check()) return;
		await Bun.sleep(200);
	} while (Date.now() < deadline);

	throw new Error('Timeout waiting for ' + description);
}

async function port(name: string, portNumber: number) {
	const mapping = await docker(['port', name, portNumber + '/tcp']);

	assert.match(mapping, /^127\.0\.0\.1:[0-9]+$/);

	return 'http://' + mapping;
}

const endpoint = await docker(['context', 'inspect', context, '--format', '{{.Endpoints.docker.Host}}']);

assert.match(endpoint, process.platform === 'win32' ? /^npipe:\/\/\/\/\.\/pipe\/dockerDesktopLinuxEngine$/ : /^unix:\/\//);
assert.equal(await docker(['image', 'inspect', '--format', '{{.Os}}/{{.Architecture}} {{.Config.User}}', image]), 'linux/amd64 10001:10001');
assert.equal(await docker(['run', '--rm', '--network', 'none', image, '--version']), 's3-hydra ' + expectedTag.slice(1));

const scratch = resolve('.local/release-smoke');

await mkdir(scratch, { recursive: true });

const base = await realpath(scratch);
const dir = await mkdtemp(join(base, 'run-'));
const password = () => randomBytes(24).toString('base64url');
const runtime = password();
const migration = password();
const pgPassword = password();
const adminPassword = password();
const keyId = randomUUID();
const keyring = JSON.stringify({ version: 1, activeKeyId: keyId, keys: { [keyId]: randomBytes(32).toString('base64') } });
const dsns = (role: string, secret: string) => 'host=pg port=5432 dbname=hydra_smoke user=' + role + ' password=' + secret + ' sslmode=require';
const canaries = [runtime, migration, pgPassword, adminPassword, keyring];

let createdNetwork: string | undefined;

try {
	await createCertificates(dir);

	await Bun.write(
		join(dir, 'bootstrap.sql'),
		`
CREATE ROLE hydra_migration LOGIN PASSWORD '${migration}';
CREATE ROLE hydra_runtime LOGIN PASSWORD '${runtime}';
ALTER DATABASE hydra_smoke OWNER TO hydra_migration;
REVOKE ALL ON DATABASE hydra_smoke FROM PUBLIC;
GRANT CONNECT ON DATABASE hydra_smoke TO hydra_runtime;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
`,
	);

	await Bun.write(join(dir, 'pg.env'), 'POSTGRES_DB=hydra_smoke\nPOSTGRES_PASSWORD=' + pgPassword + '\n');
	await Bun.write(join(dir, 'migrate.env'), 'HYDRA_MIGRATION_DSN=' + dsns('hydra_migration', migration) + '\n');
	await Bun.write(join(dir, 'runtime.env'), 'HYDRA_DATABASE_DSN=' + dsns('hydra_runtime', runtime) + '\nHYDRA_MASTER_KEYRING=' + keyring + '\n');
	await Bun.write(join(dir, 'bootstrap.env'), 'HYDRA_BOOTSTRAP_LOGIN=smoke-admin\nHYDRA_BOOTSTRAP_PASSWORD=' + adminPassword + '\n');

	const config = {
		installationId : randomUUID(),
		siteId         : randomUUID(),
		instanceIdEnv  : 'HYDRA_POD_UID',
		listeners      : {
			s3               : '0.0.0.0:19000',
			management       : '0.0.0.0:19001',
			peer             : '127.0.0.1:19002',
			operations       : '0.0.0.0:19090',
			allowNonLoopback : true,
		},
		database: {
			dsnEnv          : 'HYDRA_DATABASE_DSN',
			migrationDsnEnv : 'HYDRA_MIGRATION_DSN',
			tlsRequired     : true,
			caCertPath      : '/run/hydra/ca.crt',
			pool            : { foreground: 4, background: 2, management: 2 },
		},
		encryption  : { keyRingEnv: 'HYDRA_MASTER_KEYRING' },
		bootstrap   : { loginEnv: 'HYDRA_BOOTSTRAP_LOGIN', passwordEnv: 'HYDRA_BOOTSTRAP_PASSWORD' },
		replication : { rejoin: { manualReviewAfter: '14d' } },
		management  : { publicOrigin: 'https://hydra.example.invalid', maxRequestBodyBytes: 262144 },
		limits      : {
			bodyMemoryBytes           : 67108864,
			maxClientRequests         : 16,
			chunkBytes                : 262144,
			sourceQueueChunks         : 4,
			smallObjectThresholdBytes : 1048576,
			repairConcurrency         : 2,
		},
		shutdown: { gracePeriod: '10s' },
	};

	await Bun.write(join(dir, 'config.json'), JSON.stringify(config));
	createdNetwork = await docker(['network', 'create', '--label', label, network]);

	await docker([
		'run',
		'-d',
		'--name',
		database,
		'--label',
		label,
		'--network',
		network,
		'--network-alias',
		'pg',
		'--env-file',
		join(dir, 'pg.env'),
		'--mount',
		'type=bind,src=' + join(dir, 'bootstrap.sql') + ',dst=/docker-entrypoint-initdb.d/01.sql,readonly',
		'--mount',
		'type=bind,src=' + join(dir, 'pg.crt') + ',dst=/fixture.crt,readonly',
		'--mount',
		'type=bind,src=' + join(dir, 'pg.key') + ',dst=/fixture.key,readonly',
		'postgres:18.6-bookworm',
		'sh',
		'-ec',
		'install -o postgres -g postgres -m 0600 /fixture.key /tmp/hydra-pg.key; exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/fixture.crt -c ssl_key_file=/tmp/hydra-pg.key',
	]);

	await eventually(
		'PostgreSQL TCP',
		async () =>
			(await execute(['docker', '--context', context, 'exec', database, 'pg_isready', '-h', 'pg', '-U', 'hydra_runtime', '-d', 'hydra_smoke'], 2_000))
				.code === 0,
	);

	const common = [
		'--label',
		label,
		'--network',
		network,
		'--read-only',
		'--cap-drop',
		'ALL',
		'--security-opt',
		'no-new-privileges',
		'--env',
		'HYDRA_POD_UID=' + randomUUID(),
		'--mount',
		'type=bind,src=' + join(dir, 'config.json') + ',dst=/run/hydra/config.json,readonly',
		'--mount',
		'type=bind,src=' + join(dir, 'ca.crt') + ',dst=/run/hydra/ca.crt,readonly',
	];

	for (let i = 0; i < 2; i++) {
		await docker(['run', '--rm', ...common, '--env-file', join(dir, 'migrate.env'), image, 'migrate', '--config', '/run/hydra/config.json']);
	}

	for (let i = 0; i < 2; i++) {
		await docker([
			'run',
			'--rm',
			...common,
			'--env-file',
			join(dir, 'runtime.env'),
			'--env-file',
			join(dir, 'bootstrap.env'),
			image,
			'bootstrap-admin',
			'--config',
			'/run/hydra/config.json',
		]);
	}

	await docker([
		'run',
		'-d',
		'--name',
		app,
		...common,
		'--env-file',
		join(dir, 'runtime.env'),
		'-p',
		'127.0.0.1::19090',
		'-p',
		'127.0.0.1::19001',
		image,
		'serve',
		'--config',
		'/run/hydra/config.json',
	]);

	const operations = await port(app, 19090);
	const management = await port(app, 19001);

	await eventually('Hydra readiness', async () => {
		const response = await fetch(operations + '/readyz', { signal: AbortSignal.timeout(1500) }).catch(() => null);

		if (!response) return false;

		const data = (await response.json()) as { s3Ready: boolean; managementReady: boolean };

		return response.ok && data.managementReady && data.s3Ready;
	});

	const login = await fetch(management + '/login', { headers: { Accept: 'text/html' } });

	assert.equal(login.status, 200);
	assert.match(await login.text(), /\/assets\/index-/);
	await docker(['kill', '--signal=TERM', app]);
	assert.equal(await docker(['wait', app], 45_000), '0');

	const logs = await execute(['docker', '--context', context, 'logs', app]);

	assert.equal(logs.code, 0);
	assert.match(logs.output, /"event":"shutdown_complete","outcome":"drained"/);
	assert.ok(canaries.every((secret) => !(logs.output + logs.diagnostics).includes(secret)));

	console.log(
		JSON.stringify({ image, version: expectedTag, migrations: 'fresh and rerun', bootstrap: 'fresh and rerun', ui: 'embedded', drain: 'SIGTERM exit 0' }),
	);
} finally {
	const ids = (await docker(['ps', '-aq', '--filter', 'label=' + label])).split(/\s/).filter(Boolean);

	if (ids.length) await docker(['rm', '-f', '-v', ...ids]);
	if (createdNetwork) await docker(['network', 'rm', createdNetwork]);
	assert.equal(dirname(await realpath(dir)), base);
	await rm(dir, { recursive: true });
	assert.equal(await docker(['ps', '-aq', '--filter', 'label=' + label]), '');
	assert.equal(await docker(['network', 'ls', '-q', '--filter', 'label=' + label]), '');
}
