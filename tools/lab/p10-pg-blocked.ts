import { readManifest, docker } from './system';

if (import.meta.main) {
	const m = await readManifest();
	const out = await docker(['exec', '-i', m.project + '-pg', 'psql', '-X', '-Atq', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', 'hydra_lab'], {
		input: "SELECT count(*) FROM pg_stat_activity WHERE usename='hydra_runtime' AND wait_event_type='Lock' AND query LIKE '%key_material%';",
	});
	const authBlocked = Number(out);

	if (!Number.isSafeInteger(authBlocked) || authBlocked < 0) throw new Error('pg_blocked_control');
	console.log(JSON.stringify({ authBlocked, scope: 'read-only superuser statistic on the owned fixture; no runtime role escalation' }));
}
