import { docker, waitFor } from './system';
import type { Manifest } from './model';

/** Disposable PG fault only: locally flushed COMMIT awaits its sync acknowledgement. */
export async function pgCommitGate(manifest: Manifest, enabled: boolean): Promise<void> {
	if (typeof enabled !== 'boolean' || !manifest.containers.some((c) => c.role === 'pg' && c.name === `${manifest.project}-pg`))
		throw new Error('pg_fault_scope');

	const sql = enabled
		? "ALTER SYSTEM SET synchronous_standby_names='FIRST 1 (hydra_fault_missing)'; SELECT pg_reload_conf();"
		: 'ALTER SYSTEM RESET synchronous_standby_names; SELECT pg_reload_conf();';

	const call = (input: string) =>
		docker(['exec', '-i', `${manifest.project}-pg`, 'psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-U', 'hydra_lab', '-d', 'hydra_lab'], { input });

	await call(sql);
	await waitFor(async () => (await call('SHOW synchronous_standby_names;')).includes('hydra_fault_missing') === enabled, 'pg commit fault gate', 3000);
}
