import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { images, binaries, type Manifest } from './model';
import { docker, labelArgs, labels } from './system';

export type Secrets = {
	replicationPassword? : string;
	pgPassword           : string;
	s3Access?            : string;
	s3Secret?            : string;
	migrationPassword?   : string;
	runtimePassword?     : string;
	keyring              : { version: number; activeKeyId: string; keys: Record<string, string> };
	controlToken         : string;
};

export async function newSecrets(manifest: Manifest): Promise<void> {
	const key = crypto.randomUUID();
	const value: Secrets = {
		...(manifest.profile === 'pg-ha' ? { replicationPassword: Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64url') } : {}),
		pgPassword: Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64url'),
		...(manifest.sourceFixture === 'minio'
			? {
					s3Access : crypto.randomUUID().replaceAll('-', '').slice(0, 20),
					s3Secret : Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64url'),
				}
			: {}),
		keyring      : { version: 1, activeKeyId: key, keys: { [key]: Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64') } },
		controlToken : Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64url'),
	};

	await writeFile(join(manifest.directory, 'private/secrets.json'), JSON.stringify(value), { mode: 0o600 });
}

export async function secrets(manifest: Manifest): Promise<Secrets> {
	return JSON.parse(await readFile(join(manifest.directory, 'private/secrets.json'), 'utf8')) as Secrets;
}

export async function preparePki(manifest: Manifest): Promise<void> {
	const volume = manifest.volumes.find((v) => v.role === 'tls')!.name;

	await docker(['volume', 'create', ...labelArgs(manifest.runId), volume]);

	let index = 0;

	const helper = async (entrypoint: string, args: string[], input?: string, extra: string[] = []) =>
		docker(
			[
				'run',
				'--rm',
				'--name',
				`${manifest.project}-pki-${index++}`,
				...labelArgs(manifest.runId),
				'--network',
				'none',
				'--read-only',
				'--cap-drop',
				'ALL',
				...extra,
				'--security-opt',
				'no-new-privileges',
				'--mount',
				`type=volume,src=${volume},dst=/tls`,
				'--mount',
				`type=bind,src=${join(manifest.directory, 'private')},dst=/export`,
				...(input === undefined ? [] : ['-i']),
				'--entrypoint',
				entrypoint,
				images.pg,
				...args,
			],
			{ input },
		);

	for (const name of ['ca', 'wrong-ca'])
		await helper('openssl', [
			'req',
			'-x509',
			'-newkey',
			'rsa:2048',
			'-nodes',
			'-keyout',
			`/tls/${name}.key`,
			'-out',
			`/tls/${name}.crt`,
			'-days',
			'2',
			'-subj',
			`/CN=Hydra-Lab-${name}-${manifest.runId}`,
		]);

	for (const name of ['pg', 'source', ...(manifest.geo ? ['peer-0', 'peer-1'] : [])]) {
		const san =
			name.startsWith('peer-') && manifest.geo
				? `DNS:s${manifest.geo.sites[Number(name.at(-1))].id.replaceAll('-', '')}.i${manifest.installationId.replaceAll('-', '')}.peer.s3-hydra.invalid`
				: name === 'pg' && manifest.profile === 'pg-ha'
					? `DNS:localhost,DNS:${manifest.project}-pg,DNS:${manifest.project}-pg-standby`
					: 'DNS:localhost';

		await helper('openssl', [
			'req',
			'-newkey',
			'rsa:2048',
			'-nodes',
			'-keyout',
			`/tls/${name}.key`,
			'-out',
			`/tls/${name}.csr`,
			'-subj',
			'/CN=localhost',
			'-addext',
			`subjectAltName=${san}`,
			...(name.startsWith('peer-') ? ['-addext', 'extendedKeyUsage=serverAuth,clientAuth'] : []),
		]);

		await helper('openssl', [
			'x509',
			'-req',
			'-in',
			`/tls/${name}.csr`,
			'-CA',
			'/tls/ca.crt',
			'-CAkey',
			'/tls/ca.key',
			'-CAcreateserial',
			'-out',
			`/tls/${name}.crt`,
			'-days',
			'2',
			'-copy_extensions',
			'copy',
		]);
	}

	const value = await secrets(manifest);

	await helper('tee', ['/tls/pg-password'], value.pgPassword);

	if (value.s3Access && value.s3Secret) {
		await helper('tee', ['/tls/s3-access'], value.s3Access);
		await helper('tee', ['/tls/s3-secret'], value.s3Secret);
		await helper('chmod', ['0600', '/tls/s3-access', '/tls/s3-secret']);
	}

	await helper(
		'tee',
		['/tls/pg_hba.conf'],
		`local all all trust\n${manifest.profile === 'pg-ha' ? 'hostssl replication hydra_replication all scram-sha-256\n' : ''}hostssl all all all scram-sha-256\nhostnossl all all all reject\n`,
	);

	if (value.replicationPassword) {
		await helper('tee', ['/tls/replication.pgpass'], `${manifest.project}-pg:5432:*:hydra_replication:${value.replicationPassword}\n`);
		await helper('chmod', ['0600', '/tls/replication.pgpass']);
		await helper('chown', ['postgres:postgres', '/tls/replication.pgpass'], undefined, ['--cap-add', 'CHOWN']);
	}

	await helper('chmod', ['0600', '/tls/pg.key', '/tls/ca.key', '/tls/source.key', '/tls/wrong-ca.key', '/tls/pg-password']);
	await helper('chown', ['postgres:postgres', '/tls/pg.key', '/tls/pg-password'], undefined, ['--cap-add', 'CHOWN']);

	for (const name of ['ca.crt', 'wrong-ca.crt', 'source.crt', 'source.key']) await helper('cp', [`/tls/${name}`, `/export/${name}`]);
	if (manifest.geo)
		for (const name of ['peer-0', 'peer-1']) {
			await helper('chmod', ['0600', `/tls/${name}.key`]);

			for (const extension of ['crt', 'key']) await helper('cp', [`/tls/${name}.${extension}`, `/export/${name}.${extension}`]);
		}
}

export function compose(manifest: Manifest) {
	const label = labels(manifest.runId);
	const volume = (role: string) => manifest.volumes.find((v) => v.role === role)!.name;
	const published = (host: number, target: number) => [{ target, published: host, host_ip: '127.0.0.1', protocol: 'tcp' }];
	const s3 = (route: 'a' | 'b') => ({
		image          : manifest.sourceFixture === 'minio' ? images.pg : images.s3,
		pull_policy    : 'never',
		container_name : `${manifest.project}-s3${route}`,
		labels         : label,
		mem_limit      : '768m',
		ports          : published(route === 'a' ? manifest.ports.s3a : manifest.ports.s3b, 9090),
		environment    : {
			COM_ADOBE_TESTING_S3MOCK_STORE_INITIAL_BUCKETS      : `local-${route}`,
			COM_ADOBE_TESTING_S3MOCK_STORE_ROOT                 : '/s3mockroot',
			COM_ADOBE_TESTING_S3MOCK_STORE_RETAIN_FILES_ON_EXIT : 'true',
			JAVA_TOOL_OPTIONS                                   : '-Xms64m -Xmx384m',
		},
		volumes: [`${volume(`s3${route}`)}:/s3mockroot`],
		...(manifest.sourceFixture === 'minio'
			? {
					user        : '0:0',
					entrypoint  : ['/fixture/minio'],
					command     : ['server', '/data', '--address', ':9090', '--console-address', '127.0.0.1:9091'],
					environment : {
						MINIO_ROOT_USER_FILE     : '/tls/s3-access',
						MINIO_ROOT_PASSWORD_FILE : '/tls/s3-secret',
						MINIO_BROWSER            : 'off',
						MINIO_UPDATE             : 'off',
					},
					volumes: [
						`${volume(`s3${route}`)}:/data`,
						`${volume('tls')}:/tls:ro`,
						{ type: 'bind', source: binaries.minio, target: '/fixture/minio', read_only: true },
					],
				}
			: {}),
	});

	const pg = (standby = false, siteTwo = false) => ({
		image          : images.pg,
		pull_policy    : 'never',
		container_name : `${manifest.project}-${siteTwo ? 'site-two-pg' : standby ? 'pg-standby' : 'pg'}`,
		labels         : label,
		mem_limit      : '512m',
		ports          : published(standby || siteTwo ? manifest.ports.pgStandby : manifest.ports.pg, 5432),
		environment    : { POSTGRES_USER: 'hydra_lab', POSTGRES_DB: 'hydra_lab', POSTGRES_PASSWORD_FILE: '/tls/pg-password' },
		command        : [
			'postgres',
			'-c',
			'ssl=on',
			'-c',
			'ssl_cert_file=/tls/pg.crt',
			'-c',
			'ssl_key_file=/tls/pg.key',
			'-c',
			'ssl_ca_file=/tls/ca.crt',
			'-c',
			'hba_file=/tls/pg_hba.conf',
			'-c',
			'shared_preload_libraries=pg_stat_statements',
		],
		volumes: [`${volume(siteTwo ? 'site-two-pg' : standby ? 'pg-standby' : 'pg')}:/var/lib/postgresql`, `${volume('tls')}:/tls:ro`],
		...(standby ? { profiles: ['standby'] } : {}),
	});

	return {
		name     : manifest.project,
		services : {
			pg: pg(),
			...(manifest.profile === 'pg-ha' ? { standby: pg(true) } : {}),
			...(manifest.geo ? { siteTwo: pg(false, true) } : {}),
			s3a : s3('a'),
			s3b : s3('b'),
		},
		networks : { default: { name: `${manifest.project}_default`, labels: label } },
		volumes  : Object.fromEntries(manifest.volumes.map((v) => [v.name, { name: v.name, external: true }])),
	};
}

export function caddyConfig(manifest: Manifest) {
	const primary = manifest.geo ? manifest.ports.hydra.slice(0, 2) : manifest.ports.hydra;
	const reverse = (upstreams: number[], mark = false) => ({
		handler        : 'reverse_proxy',
		upstreams      : upstreams.map((port) => ({ dial: `127.0.0.1:${port}` })),
		load_balancing : {
			selection_policy: { policy: 'round_robin' },
			...(mark ? { try_duration: '1s', try_interval: '50ms', retry_match: [{ method: ['GET', 'HEAD'] }] } : {}),
		},
		...(mark
			? {
					health_checks: {
						active: {
							uri           : '/ready-probe',
							upstream      : `127.0.0.1:${manifest.ports.control}`,
							headers       : { 'X-Hydra-Lab-Health-Target': ['{http.reverse_proxy.active.target_upstream}'] },
							interval      : '1s',
							timeout       : '500ms',
							fails         : 1,
							passes        : 2,
							expect_status : 200,
						},
					},
				}
			: {}),
		transport : { protocol: 'http', compression: false },
		headers   : {
			request: { set: { 'X-Hydra-Lab-Front-Request': ['{http.request.uuid}'] } },
			...(mark ? { response: { set: { 'X-Hydra-Lab-Upstream': ['{http.reverse_proxy.upstream.address}'] } } } : {}),
		},
		flush_interval: -1,
	});
	const source = (port: number, upstream: number) => ({
		listen                  : [`127.0.0.1:${port}`],
		routes                  : [{ handle: [reverse([upstream])] }],
		tls_connection_policies : [{}],
		automatic_https         : { disable: true },
		protocols               : ['h1', 'h2'],
	});
	const errors = (s3: boolean) => ({
		routes: [
			{
				handle: [
					{
						handler     : 'static_response',
						status_code : 503,
						headers     : { 'Content-Type': [s3 ? 'application/xml' : 'application/json'], 'Retry-After': ['1'], 'Cache-Control': ['no-store'] },
						body        : s3
							? '<?xml version="1.0" encoding="UTF-8"?><Error><Code>ServiceUnavailable</Code><Message>Gateway temporarily unavailable; operation outcome may be unknown</Message></Error>'
							: '{"error":"service_unavailable","message":"Gateway temporarily unavailable; operation outcome may be unknown"}',
					},
				],
			},
		],
	});

	return {
		admin   : { disabled: true, config: { persist: false } },
		storage : { module: 'file_system', root: join(manifest.directory, 'private/caddy-storage') },
		logging : { logs: { default: { exclude: ['http.log.error', 'http.handlers.reverse_proxy'] } } },
		apps    : {
			tls: {
				certificates: {
					load_files: [{ certificate: join(manifest.directory, 'private/source.crt'), key: join(manifest.directory, 'private/source.key') }],
				},
			},
			http: {
				servers: {
					...(manifest.geo
						? {
								managementTwo: {
									listen : [`127.0.0.1:${manifest.ports.managementTwoLb}`],
									routes : [
										{
											handle: [
												reverse(
													manifest.ports.hydra.slice(2).map((p) => p.management),
													true,
												),
											],
										},
									],
									tls_connection_policies : [{}],
									automatic_https         : { disable: true },
									protocols               : ['h1', 'h2'],
									errors                  : errors(false),
								},
								s3Two: {
									listen : [`127.0.0.1:${manifest.ports.s3TwoLb}`],
									routes : [
										{
											handle: [
												reverse(
													manifest.ports.hydra.slice(2).map((p) => p.s3),
													true,
												),
											],
										},
									],
									tls_connection_policies : [{}],
									automatic_https         : { disable: true },
									protocols               : ['h1', 'h2'],
									errors                  : errors(true),
								},
							}
						: {}),
					sourceA : source(manifest.ports.sourceA, manifest.ports.tcpA),
					sourceB : source(manifest.ports.sourceB, manifest.ports.tcpB),
					s3      : {
						errors : errors(true),
						listen : [`127.0.0.1:${manifest.ports.s3Lb}`],
						routes : [
							{
								handle: [
									reverse(
										primary.map((p) => (manifest.runtimeProfile?.frontFaults ? p.frontS3 : p.s3)),
										true,
									),
								],
							},
						],
						tls_connection_policies : [{}],
						automatic_https         : { disable: true },
						protocols               : ['h1', 'h2'],
					},
					management: {
						errors : errors(false),
						listen : [`127.0.0.1:${manifest.ports.managementLb}`],
						routes : [
							{
								handle: [
									reverse(
										primary.map((p) => p.management),
										true,
									),
								],
							},
						],
						tls_connection_policies : [{}],
						automatic_https         : { disable: true },
						protocols               : ['h1', 'h2'],
					},
					labOperations: {
						listen : [`127.0.0.1:${manifest.ports.lb}`],
						routes : [
							{
								handle: [
									reverse(
										manifest.ports.hydra.map((p) => p.operations),
										true,
									),
								],
							},
						],
						automatic_https : { disable: true },
						protocols       : ['h1'],
					},
				},
			},
		},
	};
}
