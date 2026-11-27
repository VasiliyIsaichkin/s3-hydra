import { SQL } from 'bun';
import { join } from 'node:path';

import { secrets } from './fixtures';
import type { Manifest } from './model';

// A real PG session, independent of Hydra pools. Closing always releases locks.
// Only owned local fixture endpoints/credentials are used, never command arguments.
export async function peerPgBarrier(m: Manifest, site: 0 | 1, kind: 'publication' | 'apply' | 'management' | 'catalog') {
	if (!m.geo) throw new Error('geo_required');

	const s = await secrets(m);
	const sql = new SQL({
		adapter           : 'postgres',
		hostname          : 'localhost',
		port              : site === 0 ? m.ports.tcpPg : m.ports.tcpPgTwo,
		username          : 'hydra_migration',
		password          : s.migrationPassword,
		database          : 'hydra_lab',
		max               : 1,
		connectionTimeout : 3,
		tls               : { ca: await Bun.file(join(m.directory, 'private/ca.crt')).text(), servername: 'localhost', rejectUnauthorized: true },
	});

	try {
		const connection = await sql.reserve({ signal: AbortSignal.timeout(5000) });

		await connection.unsafe(
			"SET search_path=hydra,pg_catalog; DO $projection$ BEGIN IF to_regprocedure('hydra.hydra_bind_projection(bigint,uuid,uuid,bigint)') IS NOT NULL THEN PERFORM hydra.hydra_bind_projection(NULL::bigint,NULL::uuid,NULL::uuid,NULL::bigint); END IF; END $projection$;",
		);

		await connection.unsafe('BEGIN');

		if (kind === 'publication') await connection.unsafe('SELECT singleton FROM publication_state FOR UPDATE');
		else if (kind === 'apply') await connection.unsafe(`SELECT pg_advisory_xact_lock(hashtextextended('${m.geo.sites[0].id}',4411))`);
		else if (kind === 'catalog') await connection.unsafe('LOCK TABLE object_revision IN SHARE MODE');
		else await connection.unsafe('SELECT pg_advisory_xact_lock(3829910763)');

		let closed = false;

		return async () => {
			if (closed) return;
			closed = true;

			try {
				await connection.unsafe('ROLLBACK');
			} finally {
				connection.release();
			}

			await sql.close({ timeout: 1 });
		};
	} catch {
		await sql.close({ timeout: 1 });

		throw new Error('peer_barrier_unavailable');
	}
}
