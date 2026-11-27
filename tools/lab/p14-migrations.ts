import assert from 'node:assert/strict';
import { join } from 'node:path';

import { secrets } from './fixtures';
import { binaries, hydraConfig, root, type Manifest } from './model';
import { geoSql } from './p11-client';
import { recordCommand, sha256, writeProof } from './p14-proof';
import { unitDatabase } from './p14-rust';

function ledger(raw: string, files: Record<string, string>, through?: number) {
	const expected = Object.keys(files)
		.filter((path) => /^migrations\/[0-9]{3}_.+\.sql$/.test(path))
		.sort();
	const found = raw.split(/\r?\n/);
	const count = through ?? expected.length;

	assert.equal(found.length, count, 'applied migration count');

	return found.map((row, index) => {
		assert.equal(row, `${index + 1}:${files[expected[index]!]}`, 'migration digest at version ' + (index + 1));

		return { version: index + 1, sha256: row.split(':')[1] };
	});
}

const ledgerSql = "SELECT version::text||':'||encode(digest,'hex') FROM hydra.schema_migration ORDER BY version";

export async function proveUpgrade(m: Manifest, directory: string, files: Record<string, string>) {
	const binary = join(root, '.local/reviews/P14/legacy-110.exe');
	const old = (await Bun.file(join(root, 'docs/reports/implementation/P13-EVIDENCE.json')).json()) as { binary: string };
	const binaryHash = await sha256(binary);

	assert.equal(binaryHash, old.binary, 'P13 provenance binary');

	const database = await unitDatabase(m, 0, 'hydra_p14_upgrade');
	const s = await secrets(m);
	const config = join(m.directory, 'p14-upgrade.json');

	await writeProof(config, { ...hydraConfig(m, 0), replication: { rejoin: { manualReviewAfter: '14d' } } });

	const opts = { env: database.env, canaries: [s.pgPassword, s.runtimePassword, s.migrationPassword, s.controlToken, ...Object.values(s.keyring.keys)] };
	const before = await recordCommand(directory, 'upgrade-110.txt', [binary, 'migrate', '--config', config], opts);

	assert.equal(before.exit, 0, 'P13 migrate');

	const original = ledger(await database.sql(ledgerSql), files, 110);
	const marker = crypto.randomUUID();
	const bind = 'SELECT hydra.hydra_bind_projection(NULL::bigint,NULL::uuid,NULL::uuid,NULL::bigint);';

	await database.sql(`SET ROLE hydra_runtime; ${bind}
		INSERT INTO audit_event(id,actor_kind,action,resource_refs,result) VALUES('${marker}','bootstrap','user_bootstrap',ARRAY[]::uuid[],'success');`);

	const after = await recordCommand(directory, 'upgrade-current.txt', [binaries.hydra, 'migrate', '--config', config], opts);

	assert.equal(after.exit, 0, 'P14 migrate');

	const upgraded = ledger(await database.sql(ledgerSql), files);

	assert(upgraded.length > 110, 'forward migrations expected');
	assert.deepEqual(upgraded.slice(0, 110), original, 'protected ledger prefix');

	assert(
		(
			await database.sql(
				`SET ROLE hydra_runtime; ${bind} SELECT action||':'||result||':'||(request_id IS NULL)::text FROM audit_event WHERE id='${marker}';`,
			)
		).endsWith('user_bootstrap:success:true'),
		'legacy audit row survived without synthetic request ID',
	);

	return { legacyBinarySha256: binaryHash, from: original.length, to: upgraded.length, ledger: upgraded, legacyAuditRowPreserved: true };
}

export async function proveFreshLedgers(m: Manifest, files: Record<string, string>) {
	const proof = [];

	for (const site of [0, 1] as const) {
		const applied = ledger(await geoSql(m, site, ledgerSql), files);
		const roleCheck = await geoSql(
			m,
			site,
			`SET ROLE hydra_runtime; DO $p14$
			 BEGIN
			  IF current_user <> 'hydra_runtime' OR pg_has_role(current_user,'hydra_migration','MEMBER') THEN
			   RAISE EXCEPTION 'unexpected role';
			  END IF;
			  BEGIN EXECUTE 'CREATE TABLE hydra.p14_privilege_canary(id integer)';
			   RAISE EXCEPTION 'runtime DDL allowed';
			  EXCEPTION WHEN insufficient_privilege THEN NULL; END;
			 END $p14$; SELECT 'runtime_readable_ddl_denied';`,
		);

		assert(roleCheck.endsWith('runtime_readable_ddl_denied'), 'runtime role cannot run DDL');
		proof.push({ site, applied, runtimeDdlDenied: true });
	}

	return proof;
}
