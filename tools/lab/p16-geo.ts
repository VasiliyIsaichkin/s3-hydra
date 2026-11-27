import assert from 'node:assert/strict';

import { Observation, type Check } from '../compat/p16-result';
import { geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { partition } from './p12-foreground';
import { waitFor } from './system';

const gated = "SELECT count(*) FROM peer_state WHERE mode='manual_rejoin_required'";

async function journalRejoin(client: AutonomousClient) {
	const path = '/sites/' + client.m.geo!.sites[1].id + '/rejoin';

	await waitFor(() => geoSql(client.m, 0, gated).then((v) => v === '1'), 'P16 persisted rejoin gate', 30000);

	const options = await client.api<{ siteRevision: string; options: { choice: string; available: boolean; preservesLocalPending: boolean }[] }>(0, path);

	assert.equal(options.status, 200);
	assert(options.value.options.some((v) => v.choice === 'journal' && v.available && v.preservesLocalPending));

	const siteRevision = options.value.siteRevision;
	const result = await client.api(0, path, 'POST', { choice: 'journal', siteRevision, reason: 'P16 local client acceptance' }, siteRevision);

	assert.equal(result.status, 202);

	try {
		await waitFor(
			async () => {
				const state = await client.api(0, '/operations/' + result.value.id);

				assert.equal(state.status, 200);
				assert(!['failed', 'blocked', 'partial'].includes(state.value.state));

				return state.value.state === 'succeeded';
			},
			'P16 retained journal rejoin',
			120000,
		);
	} catch {
		assert.match(result.value.id, /^[0-9a-f-]{36}$/);

		const row = await geoSql(
			client.m,
			0,
			"SELECT json_build_object('phase',phase,'reason',safe_error) FROM hydra.recovery_operation WHERE id='" + result.value.id + "'",
		);
		const scans = await geoSql(
			client.m,
			0,
			"SELECT coalesce(json_agg(json_build_object('state',state,'reason',safe_error)),'[]') FROM hydra.recovery_binding_scan WHERE operation_id='" +
				result.value.id +
				"'",
		);

		throw new Observation({ operation: JSON.parse(row), scans: JSON.parse(scans) });
	}

	assert.equal(await geoSql(client.m, 0, gated), '0');

	return result.value.id;
}

export async function geoClients(
	client : AutonomousClient,
	check  : Check,
	node   : (phase: 'offline' | 'online', path: 'partition' | 'journal') => Promise<void>,
	path   : 'partition' | 'journal',
) {
	let disconnected = false;

	await check(path + '-disconnect', 'owned WAN peer routes disabled; independent client observations recorded', async () => {
		await client.bothCaughtUp();

		try {
			await partition(client, false);
			await node('offline', path);

			if (path === 'journal') await geoSql(client.m, 0, "UPDATE peer_state SET last_seen=clock_timestamp()-interval '15 days'");
			disconnected = true;
		} finally {
			await partition(client, true);
		}

		return { peerRoutesRestored: disconnected, simulatedDaysAbsent: path === 'journal' ? 15 : null };
	});

	await check(path + '-resume', 'both peers caught up and independent client readbacks recorded', async () => {
		assert(disconnected);

		const operation = path === 'journal' ? await journalRejoin(client) : undefined;

		await client.bothCaughtUp();
		await node('online', path);

		return { bothCaughtUp: true, operation };
	});
}
