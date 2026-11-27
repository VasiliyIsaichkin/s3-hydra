import { join } from 'node:path';

import { root, type Manifest } from './model';
import { geoSql, PeerClient } from './p11-client';
import { assertSecretOutputAbsent } from './secret-output';

/** Bounded metadata evidence before owned cleanup; never read credentials or bodies. */
export async function recoveryFailureEvidence(m: Manifest) {
	if (m.profile !== 'geo') return;

	const queries = {
		operations:
			"SELECT COALESCE(jsonb_agg(to_jsonb(r)),'[]')::text FROM (SELECT id,kind,phase,safe_error,progress FROM hydra.recovery_operation ORDER BY created_at DESC LIMIT 20) r",
		scans: "SELECT COALESCE(jsonb_agg(to_jsonb(r)),'[]')::text FROM (SELECT operation_id,source_id,state,safe_error,generation,child_operation FROM hydra.recovery_binding_scan LIMIT 50) r",
		observation:
			"SELECT COALESCE(jsonb_agg(to_jsonb(r)),'[]')::text FROM (SELECT source_id,phase,stage,pages,objects_listed,last_error,lease_token,requested_operation FROM observation_checkpoint LIMIT 50) r",
	};
	const records: unknown[] = [];

	for (const site of [0, 1] as const)
		for (const [name, query] of Object.entries(queries)) {
			try {
				records.push({ site, name, value: JSON.parse(await geoSql(m, site, query)) });
			} catch {
				records.push({ site, name, unavailable: true });
			}
		}

	const raw = JSON.stringify({ runId: m.runId, capturedAt: new Date().toISOString(), records }, null, 2);

	assertSecretOutputAbsent(raw, [...PeerClient.canaries].filter(Boolean));
	await Bun.write(join(root, '.local/results', m.runId, 'P13-failure-metadata.json'), raw);
}
