import { join, resolve } from 'node:path';

import { faultSchedule } from './generator';

export const root = resolve(import.meta.dir, '../..');
export const labBase = join(root, '.local/lab');
export const owner = 's3-hydra-local-lab-v1';
export const dockerContext = 'desktop-linux';
export const images = { pg: 'postgres:18.6-bookworm', s3: 'adobe/s3mock:5.2.3' };
export const binaries = {
	caddy        : join(root, '.local/bin/caddy-2.11.7/caddy.exe'),
	toxiproxy    : join(root, '.local/bin/toxiproxy-server-2.13.0.exe'),
	hydra        : join(root, 'target/debug/s3-hydra.exe'),
	hydraRelease : join(root, 'target/release/s3-hydra.exe'),
	minio        : join(root, '.local/bin/minio-RELEASE.2025-09-07T16-13-09Z/minio'),
};

type Profile = 'smoke' | 'site' | 'pg-ha' | 'geo';
export type Identity = { pid: number; startedAt: string; executable: string };
export type ProcessRecord = Identity & { name: string; instanceId?: string; exitCode?: number | null; exitSignal?: NodeJS.Signals | null };
export type Manifest = ReturnType<typeof createManifest>;
export type InstanceOptions = { instances?: 1 | 2 | 4; pgMode?: 'sync' | 'async'; pgLossCase?: boolean };

export function createManifest(profile: string, seed: number, sourceFixture: 's3mock' | 'minio' = 's3mock', options: InstanceOptions = {}) {
	if (!['smoke', 'site', 'pg-ha', 'geo'].includes(profile)) throw new Error(`profile_unavailable: ${profile}`);
	if (!Number.isSafeInteger(seed)) throw new Error('seed_invalid');
	if (options.instances !== undefined && (profile !== 'site' || ![1, 2, 4].includes(options.instances))) throw new Error('instances_scope_invalid');
	if (options.pgMode !== undefined && (profile !== 'pg-ha' || !['sync', 'async'].includes(options.pgMode))) throw new Error('pg_mode_scope_invalid');
	if (options.pgLossCase !== undefined && (profile !== 'pg-ha' || options.pgMode !== 'async' || typeof options.pgLossCase !== 'boolean'))
		throw new Error('pg_loss_scope_invalid');

	const count = profile === 'smoke' ? 1 : profile === 'geo' ? 4 : (options.instances ?? 2);

	const runId = crypto.randomUUID();
	const project = `hydra-lab-${runId}`;
	const siteId = crypto.randomUUID();

	return {
		schemaVersion: profile === 'geo' ? 2 : 1,
		owner,
		runId,
		profile: profile as Profile,
		seed,
		sourceFixture,
		runtimeProfile: {
			build              : 'debug' as 'debug' | 'release',
			listPerSecond      : 1,
			gracePeriodMs      : 10000,
			frontFaults        : false,
			recoveryEpoch      : 0,
			historyLost        : false,
			workerLimit        : null as number | null,
			expandedBudget     : false,
			recoveryStandalone : false,
		},
		pgHa:
			profile === 'pg-ha'
				? {
						mode        : options.pgMode ?? 'sync',
						lossCase    : options.pgLossCase ?? false,
						initialized : false,
						writer      : 'primary' as 'primary' | 'standby',
						fenced      : false,
						term        : 0,
					}
				: null,
		installationId: crypto.randomUUID(),
		siteId,
		geo:
			profile === 'geo'
				? {
						primarySiteId : siteId,
						sites         : [
							{ id: siteId, name: 'site-one', containerRole: 'pg', firstInstance: 0 },
							{ id: crypto.randomUUID(), name: 'site-two', containerRole: 'site-two-pg', firstInstance: 2 },
						],
					}
				: null,
		createdAt : new Date().toISOString(),
		status    : 'created',
		project,
		dockerContext,
		directory : join(labBase, runId),
		ports     : {
			pg              : 0,
			pgStandby       : 0,
			tcpPgTwo        : 0,
			peerOne         : 0,
			peerTwo         : 0,
			managementTwoLb : 0,
			s3TwoLb         : 0,
			s3a             : 0,
			s3b             : 0,
			semanticA       : 0,
			semanticB       : 0,
			tcpA            : 0,
			tcpB            : 0,
			tcpPg           : 0,
			sourceA         : 0,
			sourceB         : 0,
			edgeA           : 0,
			edgeB           : 0,
			toxiproxy       : 0,
			control         : 0,
			lb              : 0,
			managementLb    : 0,
			s3Lb            : 0,
			hydra           : Array.from({ length: count }, () => ({ s3: 0, management: 0, peer: 0, operations: 0, frontS3: 0 })),
		},
		sources: [
			{ route: 'A', bucket: 'local-a', origin: '' },
			{ route: 'B', bucket: 'local-b', origin: '' },
		],
		volumes: ['pg', 's3a', 's3b', 'tls', ...(profile === 'pg-ha' ? ['pg-standby'] : []), ...(profile === 'geo' ? ['site-two-pg'] : [])].map((role) => ({
			role,
			name: `${project}-${role}`,
		})),
		containers: ['pg', 's3a', 's3b', ...(profile === 'pg-ha' ? ['pg-standby', 'pg-basebackup'] : []), ...(profile === 'geo' ? ['site-two-pg'] : [])].map(
			(role) => ({ role, name: `${project}-${role}` }),
		),
		networks       : [{ name: `${project}_default` }],
		processes      : [] as ProcessRecord[],
		processHistory : [] as ProcessRecord[],
		faultSchedule  : faultSchedule(seed),
	};
}

export function hydraConfig(manifest: Manifest, index: number) {
	const ports = manifest.ports.hydra[index];
	const divisor = manifest.profile === 'smoke' || manifest.profile === 'geo' || manifest.runtimeProfile?.expandedBudget ? 2 : manifest.ports.hydra.length;
	const site = manifest.geo?.sites[index < 2 ? 0 : 1];
	const workers = manifest.runtimeProfile?.workerLimit;

	if (manifest.runtimeProfile?.expandedBudget && (manifest.profile !== 'site' || manifest.ports.hydra.length !== 4)) throw new Error('expanded_budget_scope');
	if (workers !== null && workers !== undefined && (!Number.isInteger(workers) || workers < 1 || workers > 4 / divisor))
		throw new Error('worker_limit_invalid');

	if (!ports) throw new Error('instance_invalid');
	return {
		installationId : manifest.installationId,
		siteId         : site?.id ?? manifest.siteId,
		instanceId     : crypto.randomUUID(),
		listeners      : Object.fromEntries((['s3', 'management', 'peer', 'operations'] as const).map((name) => [name, `127.0.0.1:${ports[name]}`])),
		database       : {
			dsnEnv          : 'HYDRA_LAB_PG_DSN',
			migrationDsnEnv : 'HYDRA_LAB_MIGRATION_DSN',
			tlsRequired     : true,
			recoveryEpoch   : manifest.runtimeProfile?.recoveryEpoch ?? 0,
			historyLost     : manifest.runtimeProfile?.historyLost ?? false,
			caCertPath      : join(manifest.directory, 'private/ca.crt'),
			pool            : { foreground: 8 / divisor, background: 4 / divisor, management: 4 / divisor },
		},
		encryption  : { keyRingEnv: 'HYDRA_LAB_KEYRING' },
		bootstrap   : { loginEnv: 'HYDRA_LAB_LOGIN', passwordEnv: 'HYDRA_LAB_PASSWORD' },
		replication : {
			rejoin: { manualReviewAfter: '14d' },
			...(manifest.geo && !manifest.runtimeProfile?.recoveryStandalone
				? {
						enabled              : true,
						initialPrimarySiteId : manifest.geo.primarySiteId,
						peer                 : {
							sites: manifest.geo.sites.map((s, i) => ({
								id       : s.id,
								name     : s.name,
								endpoint : `https://localhost:${i === 0 ? manifest.ports.peerOne : manifest.ports.peerTwo}`,
							})),
							caCertPath : join(manifest.directory, 'private/ca.crt'),
							certPath   : join(manifest.directory, `private/peer-${index < 2 ? 0 : 1}.crt`),
							keyPath    : join(manifest.directory, `private/peer-${index < 2 ? 0 : 1}.key`),
						},
					}
				: {}),
		},
		limits: {
			bodyMemoryBytes           : 134217728 / divisor,
			maxClientRequests         : 64 / divisor,
			chunkBytes                : 262144,
			sourceQueueChunks         : 4,
			smallObjectThresholdBytes : 1048576,
			repairConcurrency         : workers ?? 4 / divisor,
		},
		management: {
			maxRequestBodyBytes : 262144,
			publicOrigin        : `https://localhost:${manifest.geo && index >= 2 ? manifest.ports.managementTwoLb : manifest.ports.managementLb}`,
		},
		shutdown    : { gracePeriod: `${manifest.runtimeProfile?.gracePeriodMs ?? 10000}ms` },
		observation : { listPerSecond: manifest.runtimeProfile?.listPerSecond ?? 1 },
		sources     : {
			tlsTrustProfiles: manifest.sources.map((source) => ({ endpointOrigin: source.origin, caCertPath: join(manifest.directory, 'private/ca.crt') })),
		},
	};
}
