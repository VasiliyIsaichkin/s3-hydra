import assert from 'node:assert/strict';
import { join } from 'node:path';

import { root } from './model';
import { PeerClient, type Entity, type GeoFixture, geoSql } from './p11-client';
import { AutonomousClient } from './p12-client';
import { partition } from './p12-foreground';
import { completeXml, element } from './p12-multipart';
import { rawObject } from './p12-native';
import { assertSecretOutputAbsent } from './secret-output';
import { waitFor } from './system';

async function conflictEvidence(client: AutonomousClient, f: GeoFixture, key: string) {
	const hex = Buffer.from(key).toString('hex'),
		sites = [];

	for (const site of [0, 1] as const) {
		const result = await geoSql(
			client.m,
			site,
			`SELECT jsonb_build_object('head',(SELECT to_jsonb(h)-'key_bytes'-'key_hash' FROM object_head h WHERE h.bucket_id='${f.bucket}' AND h.key_bytes=decode('${hex}','hex')),'revisions',(SELECT jsonb_agg(jsonb_build_object('id',r.id,'kind',r.kind,'origin',r.origin_site,'order',r.logical_order)) FROM object_revision r WHERE r.bucket_id='${f.bucket}' AND r.key_bytes=decode('${hex}','hex')),'jobs',(SELECT jsonb_agg(to_jsonb(j)) FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id='${f.bucket}' AND r.key_bytes=decode('${hex}','hex')),'attempts',(SELECT jsonb_agg(jsonb_build_object('id',m.id,'operation',m.operation_id,'source',m.source_id,'phase',m.request_phase,'verification',m.verification_state,'lease',m.lease_token,'dispatch',m.dispatch_token,'selection',m.selection_guard,'expected',m.expected_native_state,'result',m.native_result)) FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id='${f.bucket}' AND o.key_bytes=decode('${hex}','hex')),'replicas',(SELECT jsonb_agg(to_jsonb(s)) FROM replica_state s JOIN object_revision r ON r.id=s.revision_id WHERE r.bucket_id='${f.bucket}' AND r.key_bytes=decode('${hex}','hex')))::text`,
		);

		const multipart = await geoSql(
			client.m,
			site,
			`SELECT COALESCE(jsonb_agg(jsonb_build_object('upload',u.logical_upload_id,'state',u.state,'generation',u.generation,'owner',u.owner_site_id,'closed',u.dispatch_closed,'sources',(SELECT jsonb_agg(to_jsonb(s)) FROM multipart_source s WHERE s.upload_id=u.logical_upload_id),'writes',(SELECT jsonb_agg(to_jsonb(w)-'authorization_context') FROM multipart_part_write w WHERE w.upload_id=u.logical_upload_id),'native',(SELECT jsonb_agg(to_jsonb(n)) FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=u.logical_upload_id))),'[]')::text FROM multipart_upload u WHERE u.bucket_id='${f.bucket}' AND u.key_bytes=decode('${hex}','hex')`,
		);

		const lifecycle = await geoSql(
			client.m,
			site,
			`SELECT jsonb_build_object('operations',(SELECT jsonb_agg(jsonb_build_object('id',id,'state',state,'revision',result_revision_id,'updatedAt',updated_at)) FROM operation WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex')),'receipts',(SELECT jsonb_agg(jsonb_build_object('attempt',r.attempt_id,'stage',r.stage,'generation',r.generation,'restoredGeneration',r.restored_generation,'recordedAt',r.recorded_at)) FROM hydra.native_response_receipt r JOIN operation o ON o.id=r.operation_id WHERE o.bucket_id='${f.bucket}' AND o.key_bytes=decode('${hex}','hex')))::text`,
		);

		sites.push({ site, state: JSON.parse(result), multipart: JSON.parse(multipart), lifecycle: JSON.parse(lifecycle) });
	}

	const native = [];

	for (const source of [0, 1] as const) {
		const r = await rawObject(client, source, key);

		native.push({ source, status: r.status, version: r.headers.get('x-amz-version-id'), body: (await r.text()).slice(0, 256) });
	}

	const evidence = JSON.stringify({ key, sites, native }, null, 2);

	assertSecretOutputAbsent(evidence, [...PeerClient.canaries]);
	await Bun.write(join(root, '.local/results', client.m.runId, 'P12-conflict-failure.json'), evidence);
}

export async function policy(client: AutonomousClient, f: GeoFixture, body: Record<string, unknown>) {
	const path = `/buckets/${f.bucket}/policy`;

	await client.bothCaughtUp();

	let old = await client.api<Entity & { desired: { versioningMode: string } }>(0, path);

	if (body.versioningMode && body.versioningMode !== old.value.desired.versioningMode) {
		// ACK and applied prefixes do not imply terminal native work. Quiesce
		// the preceding healthy fixture before issuing one versioning mutation.
		await waitFor(
			async () =>
				(await geoSql(
					client.m,
					0,
					`SELECT
			 NOT EXISTS(SELECT 1 FROM multipart_upload WHERE bucket_id='${f.bucket}' AND state NOT IN ('completed','aborted'))
			 AND NOT EXISTS(SELECT 1 FROM operation WHERE bucket_id='${f.bucket}' AND state IN ('prepared','indeterminate'))
			 AND NOT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id='${f.bucket}' AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed','create_dispatched','staging'))
			 AND NOT EXISTS(SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id='${f.bucket}' AND j.state<>'complete')
			 AND NOT EXISTS(SELECT 1 FROM native_policy_attempt WHERE bucket_id='${f.bucket}' AND state IN ('dispatched','unknown'))`,
				)) === 't',
			'fixture versioning terminal drain',
			60000,
		);

		await client.bothCaughtUp();
		old = await client.api(0, path);
	}

	const reply = await client.api(0, path, 'PATCH', body, old.value.revision);

	const response = JSON.stringify(reply.value);

	assertSecretOutputAbsent(response, [...PeerClient.canaries]);
	assert.equal(reply.status, 202, 'explicit bucket policy: ' + response);

	await waitFor(
		async () => {
			const r = await client.api<Entity & { applyState: string }>(0, path);

			assert.notEqual(r.value.applyState, 'blocked');

			return r.value.applyState === 'applied';
		},
		'native policy readback',
		120000,
	);

	await client.bothCaughtUp();

	await waitFor(
		async () => (await geoSql(client.m, 0, `SELECT NOT EXISTS(SELECT 1 FROM bucket_barrier_slot WHERE bucket_id='${f.bucket}')`)) === 't',
		'policy barrier release',
		60000,
	);
}

type Kind = 'put' | 'delete' | 'copy' | 'complete';
type Mutation = { version: string; body?: string };

async function mutation(client: AutonomousClient, f: GeoFixture, site: 0 | 1, key: string, kind: Kind, source: string): Promise<Mutation> {
	const body = `P12 bytes ${kind} site ${site}`;

	if (kind === 'complete') {
		const created = await client.s3(site, f.pair, f.name, key, 'POST', undefined, '?uploads');
		const createdText = await created.text();

		assertSecretOutputAbsent(createdText, [...PeerClient.canaries]);

		assert.equal(created.status, 200, 'multipart create on site ' + site + ': ' + createdText.slice(0, 512));

		const q = '?uploadId=' + encodeURIComponent(element(createdText, 'UploadId'));
		const part = await client.s3(site, f.pair, f.name, key, 'PUT', body, q + '&partNumber=1');
		const partText = await part.text();

		assertSecretOutputAbsent(partText, [...PeerClient.canaries]);

		assert.equal(part.status, 200, 'multipart part on site ' + site + ': ' + partText.slice(0, 512));

		const etag = part.headers.get('etag');

		assert(etag);

		const done = await client.s3(site, f.pair, f.name, key, 'POST', completeXml([{ etag }]), q);
		const text = await done.text();

		assertSecretOutputAbsent(text, [...PeerClient.canaries]);

		assert.equal(done.status, 200, 'multipart complete on site ' + site + ': ' + text.slice(0, 512));

		assert(!text.includes('<Error>'));

		const version = done.headers.get('x-amz-version-id');

		assert(version && version !== 'null');

		return { version, body };
	}

	const r = await client.s3(
		site,
		f.pair,
		f.name,
		key,
		kind === 'delete' ? 'DELETE' : 'PUT',
		kind === 'put' ? body : undefined,
		'',
		kind === 'copy' ? { 'x-amz-copy-source': '/' + f.name + '/' + source } : {},
	);

	const text = await r.text();

	assertSecretOutputAbsent(text, [...PeerClient.canaries]);
	assert.equal(r.status, kind === 'delete' ? 204 : 200, `concurrent ${kind} on ${site}: ${text.slice(0, 512)}`);

	const version = r.headers.get('x-amz-version-id');

	assert(version && version !== 'null');

	assert(!text.includes('<Error>'));

	return { version, ...(kind !== 'delete' ? { body: kind === 'copy' ? 'copy source bytes' : body } : {}) };
}

export async function autonomousConflicts(client: AutonomousClient, f: GeoFixture, only?: { a: Kind; b: Kind; mode: 'primary_site' | 'time_order' }) {
	const pairs: string[] = [];

	await policy(client, f, { versioningMode: 'enabled' });

	const source = 'p12-copy-source-' + crypto.randomUUID();
	const sourcePut = await client.s3(0, f.pair, f.name, source, 'PUT', 'copy source bytes');

	assert.equal(sourcePut.status, 200);
	await sourcePut.arrayBuffer();
	await client.bothCaughtUp();

	const kinds: Kind[] = ['put', 'delete', 'copy', 'complete'];

	for (const mode of ['primary_site', 'time_order']) {
		if (only && only.mode !== mode) continue;
		await policy(client, f, { conflictMode: mode });

		for (const a of kinds)
			for (const b of kinds) {
				if (only && (only.a !== a || only.b !== b)) continue;

				const key = `p12-conflict-${mode}-${a}-${b}-${crypto.randomUUID()}`;
				const hex = Buffer.from(key).toString('hex');

				let changes: Mutation[] = [];

				console.log(JSON.stringify({ case: 'P12-NATIVE-PAIR-START', mode, a, b }));

				await partition(client, false);

				try {
					changes = [await mutation(client, f, 0, key, a, source), await mutation(client, f, 1, key, b, source)];
				} catch (error) {
					await conflictEvidence(client, f, key);

					throw error;
				} finally {
					await partition(client, true);
				}

				await client.bothCaughtUp();

				try {
					await waitFor(
						async () => {
							for (const site of [0, 1] as const)
								if (
									(await geoSql(
										client.m,
										site,
										`SELECT EXISTS(SELECT 1 FROM head_resolution WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex') AND settled AND NOT superseded)`,
									)) !== 't'
								)
									return false;

							return true;
						},
						'two-site conflict settled ' + a + '/' + b,
						90000,
					);

					// Independent ordering oracle: raw authored HLCs, not the reducer's head.
					const winner = await geoSql(
						client.m,
						0,
						`SELECT origin_site::text FROM object_revision r LEFT JOIN local_projection_fact l ON l.kind='object_commit' AND l.identity=r.id::text LEFT JOIN applied_projection_fact p ON p.kind='object_commit' AND p.identity=r.id::text WHERE r.bucket_id='${f.bucket}' AND r.key_bytes=decode('${hex}','hex') AND r.kind IN ('put','delete') ORDER BY ${mode === 'primary_site' ? `(origin_site='${client.m.geo!.sites[0].id}') DESC,` : ''}COALESCE((r.clock).utc_ms,(l.clock).utc_ms,(p.event_clock).utc_ms) DESC,COALESCE((r.clock).logical_counter,(l.clock).logical_counter,(p.event_clock).logical_counter) DESC,origin_site DESC,r.id DESC LIMIT 1`,
					);
					const selected = winner === client.m.geo!.sites[0].id ? 0 : 1;

					for (const site of [0, 1] as const) {
						for (const change of changes) {
							const exact = await client.s3(site, f.pair, f.name, key, 'GET', undefined, '?versionId=' + change.version);

							assert.equal(exact.status, change.body === undefined ? 405 : 200, 'both successful versions survive');

							if (change.body !== undefined) assert.equal(await exact.text(), change.body);
							else await exact.arrayBuffer();
						}

						const current = await client.s3(site, f.pair, f.name, key);

						assert.equal(current.status, changes[selected].body === undefined ? 404 : 200, 'current follows selected history');

						if (changes[selected].body !== undefined) assert.equal(await current.text(), changes[selected].body);
						else await current.arrayBuffer();

						assert.equal(
							await geoSql(
								client.m,
								site,
								`SELECT count(*) FROM object_version WHERE bucket_id='${f.bucket}' AND key_bytes=decode('${hex}','hex') AND logical_removed_at IS NULL`,
							),
							'2',
							'selection creates no logical PUT',
						);
					}

					await waitFor(
						async () => {
							for (const native of [0, 1] as const) {
								const r = await rawObject(client, native, key);
								const actual = await r.text();

								if (changes[selected].body === undefined ? r.status !== 404 : r.status !== 200 || actual !== changes[selected].body)
									return false;
							}

							return true;
						},
						'AS IS physical current follows selection ' + mode + ' ' + a + '/' + b,
						60000,
					);
				} catch (e) {
					await conflictEvidence(client, f, key);

					throw e;
				}

				console.log(JSON.stringify({ case: 'P12-NATIVE-PAIR', mode, a, b, pass: true }));
				pairs.push(`PAIR:${mode}:${a}:${b}`);
			}
	}

	return only ? pairs : [...pairs, 'T12-CONFLICT:mutation-pairs', 'T12-CONFLICT:both-policies', 'T12-VERSIONS:both-successful'];
}
