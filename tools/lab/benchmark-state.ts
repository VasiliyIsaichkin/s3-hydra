import { control } from './resources';
import { docker } from './system';
import type { Manifest } from './model';

/** Read-only snapshots of this run's disposable PG, with explicitly estimated SQL attribution. */
export async function benchmarkState(manifest: Manifest) {
	const sql = `SELECT json_build_object(
'database',(SELECT json_build_object('commits',xact_commit,'rollbacks',xact_rollback,'read',blks_read,'hit',blks_hit) FROM pg_stat_database WHERE datname=current_database()),
'wal',(SELECT json_build_object('bytes',wal_bytes::text,'records',wal_records) FROM pg_stat_wal),
'repair',(SELECT json_build_object('completedJobs',count(*) FILTER (WHERE j.state='complete' AND j.attempt_count>0),'completedBytes',coalesce(sum(r.bytes_count) FILTER (WHERE j.state='complete' AND j.attempt_count>0),0),'pendingJobs',count(*) FILTER (WHERE j.state<>'complete'),'oldestAgeSeconds',coalesce(max(extract(epoch FROM clock_timestamp()-j.next_attempt_at)) FILTER (WHERE j.state<>'complete'),0)) FROM hydra.repair_job j JOIN hydra.object_revision r ON r.id=j.revision_id),
'statements',(SELECT json_agg(t) FROM (SELECT CASE WHEN u.rolname<>'hydra_runtime' THEN 'harness' WHEN query ~* 'observation_|observed_object|observer_|native_policy' THEN 'observer_policy' WHEN query ~* 'repair_job|inventory_job|staging|multipart' THEN 'recovery_or_shared' ELSE 'foreground_or_shared' END AS scope,sum(calls)::bigint AS calls,sum(total_exec_time) AS exec_ms FROM pg_stat_statements s JOIN pg_roles u ON u.oid=s.userid GROUP BY 1) t),
'activity',(SELECT json_agg(t) FROM (SELECT application_name,state,count(*) AS connections FROM pg_stat_activity WHERE datname=current_database() GROUP BY 1,2) t));`;
	const [pg, a, b] = await Promise.all([
		docker(['exec', '-i', manifest.project + '-pg', 'psql', '-X', '-Atq', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', 'hydra_lab'], { input: sql }),
		control(manifest, 'stats', { route: 'A' }),
		control(manifest, 'stats', { route: 'B' }),
	]);

	return {
		at             : new Date().toISOString(),
		pg             : JSON.parse(pg),
		native         : { A: a, B: b },
		sqlAttribution : 'estimated by role and query tables; shared queries remain explicitly ambiguous',
	};
}
