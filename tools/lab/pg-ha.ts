import { join } from 'node:path';

import { secrets } from './fixtures';
import { images, labBase, type Manifest } from './model';
import { assertOwnedLabels, safeRunPath } from './ownership';
import { inspect } from './resources';
import { docker, identity, labelArgs, saveManifest, waitFor } from './system';

type Role = 'primary' | 'standby';
type Status = {
	recovery           : boolean;
	systemId           : string;
	timeline           : number;
	checkpointTimeline : number;
	lsn                : string;
	receiveLsn         : string | null;
	paused             : boolean | null;
	replayState        : string | null;
	replication        : { application: string; state: string; sync: string; flushLsn: string; replayLsn: string }[] | null;
};

const dataDirectory = '/var/lib/postgresql/18/docker';

async function owned(m: Manifest, role: Role) {
	if (m.profile !== 'pg-ha' || !m.pgHa) throw new Error('pg_ha_scope');
	await safeRunPath(labBase, m.runId, true);

	const name = `${m.project}-${role === 'primary' ? 'pg' : 'pg-standby'}`;
	const value = await inspect('container', name);

	if (!value) throw new Error('pg_ha_container_missing');
	assertOwnedLabels(value.Config?.Labels ?? {}, m.runId);

	return { name, value };
}

async function sql(m: Manifest, role: Role, input: string) {
	const { name } = await owned(m, role);

	return docker(['exec', '-i', name, 'psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', 'hydra_lab'], { input });
}

export async function pgStatus(m: Manifest, role: Role): Promise<Status> {
	return JSON.parse(
		await sql(
			m,
			role,
			`SELECT json_build_object('recovery',pg_is_in_recovery(),'systemId',(pg_control_system()).system_identifier::text,'timeline',CASE WHEN pg_is_in_recovery() THEN (pg_control_checkpoint()).timeline_id ELSE (pg_split_walfile_name(pg_walfile_name(pg_current_wal_lsn()))).timeline_id END,'checkpointTimeline',(pg_control_checkpoint()).timeline_id,'lsn',CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_flush_lsn() END::text,'receiveLsn',pg_last_wal_receive_lsn()::text,'paused',CASE WHEN pg_is_in_recovery() THEN pg_is_wal_replay_paused() END,'replayState',CASE WHEN pg_is_in_recovery() THEN pg_get_wal_replay_pause_state() END,'replication',(SELECT json_agg(json_build_object('application',application_name,'state',state,'sync',sync_state,'flushLsn',flush_lsn::text,'replayLsn',replay_lsn::text)) FROM pg_stat_replication));`,
		),
	);
}

function lsn(value: string) {
	if (!/^[0-9A-F]+\/[0-9A-F]+$/.test(value)) throw new Error('pg_lsn_invalid');

	const [hi, lo] = value.split('/');

	return (BigInt(`0x${hi}`) << 32n) + BigInt(`0x${lo}`);
}

export async function waitReplay(m: Manifest, horizon?: string) {
	const target = horizon ?? (await pgStatus(m, 'primary')).lsn;

	await waitFor(async () => lsn((await pgStatus(m, 'standby')).lsn) >= lsn(target), 'PG standby replay horizon', 15000);

	return { horizon: target, standby: await pgStatus(m, 'standby') };
}

export async function initializeStandby(m: Manifest) {
	if (m.profile !== 'pg-ha' || !m.pgHa) throw new Error('pg_ha_scope');

	const value = await secrets(m);

	if (!value.replicationPassword || !/^[A-Za-z0-9_-]{43}$/.test(value.replicationPassword)) throw new Error('pg_replication_credential_missing');
	if (!m.pgHa.initialized) {
		if ((await sql(m, 'primary', 'SHOW data_directory;')) !== dataDirectory) throw new Error('pg_data_root_unexpected');

		await sql(
			m,
			'primary',
			`SET log_statement='none'; SET log_min_error_statement='panic'; CREATE ROLE hydra_replication LOGIN REPLICATION PASSWORD '${value.replicationPassword}'; ALTER SYSTEM SET max_slot_wal_keep_size='256MB'; SELECT pg_reload_conf(); SELECT pg_create_physical_replication_slot('hydra_standby',true);`,
		);

		const volume = m.volumes.find((v) => v.role === 'pg-standby')!.name;
		const tls = m.volumes.find((v) => v.role === 'tls')!.name;

		for (const name of [volume, tls]) {
			const item = await inspect('volume', name);

			if (!item) throw new Error('pg_ha_volume_missing');
			assertOwnedLabels(item.Labels ?? {}, m.runId);
		}

		const base = [
			'run',
			'--rm',
			'--name',
			`${m.project}-pg-basebackup`,
			...labelArgs(m.runId),
			'--mount',
			`type=volume,src=${volume},dst=/var/lib/postgresql`,
			'--mount',
			`type=volume,src=${tls},dst=/tls,readonly`,
		];

		await docker([...base, '--network', 'none', '--entrypoint', 'chown', images.pg, 'postgres:postgres', '/var/lib/postgresql']);

		const connection = `host=${m.project}-pg port=5432 user=hydra_replication application_name=hydra_standby sslmode=verify-full sslrootcert=/tls/ca.crt passfile=/tls/replication.pgpass`;

		await docker([
			...base,
			'--network',
			`${m.project}_default`,
			'--user',
			'postgres',
			'--entrypoint',
			'pg_basebackup',
			images.pg,
			'--dbname',
			connection,
			'--pgdata',
			dataDirectory,
			'--write-recovery-conf',
			'--wal-method',
			'stream',
			'--slot',
			'hydra_standby',
			'--checkpoint',
			'fast',
		]);
	}

	await docker([
		'compose',
		'--project-name',
		m.project,
		'--file',
		join(m.directory, 'compose.json'),
		'up',
		'--detach',
		'--no-build',
		'--pull',
		'never',
		'standby',
	]);

	await waitFor(
		async () => {
			try {
				return (await pgStatus(m, 'standby')).recovery;
			} catch {
				return false;
			}
		},
		'PG standby start',
		30000,
	);

	await waitReplay(m);

	await sql(
		m,
		'primary',
		m.pgHa.mode === 'sync'
			? "ALTER SYSTEM SET synchronous_standby_names='FIRST 1 (hydra_standby)'; SELECT pg_reload_conf();"
			: 'ALTER SYSTEM RESET synchronous_standby_names; SELECT pg_reload_conf();',
	);

	await waitFor(
		async () =>
			(await pgStatus(m, 'primary')).replication?.some(
				(r) => r.application === 'hydra_standby' && r.state === 'streaming' && (m.pgHa!.mode !== 'sync' || r.sync === 'sync'),
			) ?? false,
		'PG streaming/sync state',
		15000,
	);

	m.pgHa.initialized = true;

	await saveManifest(m);
}

export async function standbyRunning(m: Manifest, enabled: boolean) {
	if (typeof enabled !== 'boolean' || m.pgHa?.fenced) throw new Error('pg_standby_control_invalid');

	const { name } = await owned(m, 'standby');

	await docker(enabled ? ['start', name] : ['stop', '--time', '0', name]);

	if (enabled)
		await waitFor(
			async () => {
				try {
					return (await pgStatus(m, 'standby')).recovery;
				} catch {
					return false;
				}
			},
			'PG standby return',
			15000,
		);

	return { enabled };
}

export async function disconnectReplication(m: Manifest) {
	if (m.pgHa?.mode !== 'async' || m.pgHa.fenced) throw new Error('pg_async_fault_scope');
	await waitReplay(m);
	await sql(m, 'standby', 'SELECT pg_wal_replay_pause();');
	await waitFor(async () => (await pgStatus(m, 'standby')).replayState === 'paused', 'PG actual replay pause', 5000);
	await sql(m, 'standby', "ALTER SYSTEM SET primary_conninfo=''; SELECT pg_reload_conf();");

	const receiver = await sql(m, 'standby', 'SELECT pid FROM pg_stat_wal_receiver;');

	if (receiver) {
		if (!/^[1-9][0-9]{0,8}$/.test(receiver)) throw new Error('pg_receiver_pid_invalid');

		const { name } = await owned(m, 'standby');

		// A paused startup process may not reap/reconfigure its existing receiver.
		// Stop precisely the PID supplied by PG inside this owned container.
		await docker(['exec', '--user', 'postgres', name, '/bin/sh', '-c', 'kill -TERM "$1"', 'wal-receiver-fault', receiver]);
	}

	await waitFor(async () => (await sql(m, 'standby', 'SELECT count(*) FROM pg_stat_wal_receiver;')) === '0', 'PG WAL receiver disconnected', 5000);

	return pgStatus(m, 'standby');
}

export async function fenceAndPromote(m: Manifest, historyLost: boolean) {
	if (typeof historyLost !== 'boolean' || !m.pgHa?.initialized || m.pgHa.fenced) throw new Error('pg_promotion_scope');
	if (m.pgHa.mode === 'async') {
		for (const process of m.processes.filter((p) => p.name.startsWith('hydra-')))
			if (await identity(process.pid)) throw new Error('pg_async_promotion_requires_quiesced_hydra');
	}

	if (historyLost && (!m.runtimeProfile.historyLost || !(m.runtimeProfile.recoveryEpoch > 0)))
		throw new Error('pg_loss_epoch_must_be_declared_before_promotion');

	const before = await pgStatus(m, 'primary');
	const replica = historyLost ? await pgStatus(m, 'standby') : (await waitReplay(m, before.lsn)).standby;

	if (!replica.recovery || replica.systemId !== before.systemId) throw new Error('pg_standby_identity_invalid');

	const route = `http://127.0.0.1:${m.ports.toxiproxy}/proxies/PG`;
	const proxy = async (body: unknown) => {
		const r = await fetch(route, {
			method  : 'POST',
			headers : { 'content-type': 'application/json' },
			body    : JSON.stringify(body),
			signal  : AbortSignal.timeout(2000),
		});

		if (!r.ok) throw new Error('pg_writer_route_failed');
		await r.body?.cancel();
	};

	await proxy({ enabled: false });

	const { name } = await owned(m, 'primary');

	await docker(['stop', '--time', '0', name]);

	await assertPrimaryFenced(m);
	m.pgHa.fenced = true;

	await saveManifest(m);

	if (replica.paused) await sql(m, 'standby', 'SELECT pg_wal_replay_resume();');
	await docker(['exec', '--user', 'postgres', `${m.project}-pg-standby`, 'pg_ctl', 'promote', '-D', dataDirectory, '-w', '-t', '15']);

	const after = await pgStatus(m, 'standby');

	if (after.recovery || after.systemId !== before.systemId || after.timeline <= before.timeline) throw new Error('pg_promotion_unverified');
	await proxy({ upstream: `127.0.0.1:${m.ports.pgStandby}`, enabled: true });
	m.pgHa.writer = 'standby';
	m.pgHa.term++;
	await saveManifest(m);

	return { before, replica, after, historyLost, oldWriterFenced: true, writerEndpoint: m.ports.tcpPg, term: m.pgHa.term };
}

export async function assertPrimaryFenced(m: Manifest) {
	if ((await owned(m, 'primary')).value.State?.Running !== false) throw new Error('pg_primary_not_fenced');
	return { oldWriterFenced: true };
}

export async function pgHaControl(m: Manifest, action: string, body: { role?: unknown; enabled?: unknown; historyLost?: unknown }) {
	if (m.profile !== 'pg-ha') throw new Error('pg_ha_scope');
	if (action === '/pg-ha/status' && (body.role === 'primary' || body.role === 'standby')) return pgStatus(m, body.role);
	if (action === '/pg-ha/wait-replay') return waitReplay(m);
	if (action === '/pg-ha/check-fence') return assertPrimaryFenced(m);
	if (action === '/pg-ha/standby' && typeof body.enabled === 'boolean') return standbyRunning(m, body.enabled);
	if (action === '/pg-ha/disconnect') return disconnectReplication(m);
	if (action === '/pg-ha/promote' && typeof body.historyLost === 'boolean') return fenceAndPromote(m, body.historyLost);
	throw new Error('pg_ha_action_invalid');
}
