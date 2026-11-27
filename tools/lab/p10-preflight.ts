import { writeFile, unlink } from 'node:fs/promises';
import { join } from 'node:path';

import { requiredResults, type CaseResult } from './acceptance-gate';
import { parseArgs } from './args';
import { createManifest, root } from './model';
import { assertOwnedLabels } from './ownership';
import { assertSecretOutputAbsent } from './secret-output';
import { labels } from './system';
import { codeSnapshot } from './test-guard';

export async function preflightControls(): Promise<CaseResult[]> {
	const cases: CaseResult[] = [];
	const args = parseArgs(['test', '--stage', 'P10', '--profile', 'site', '--suite', 'acceptance']);

	let rejected = false;

	try {
		parseArgs(['test', '--stage', 'P10', '--profile', 'providers']);
	} catch {
		rejected = true;
	}

	cases.push({ id: 'T10-BASE-01:args', pass: args.stage === 'P10' && rejected });

	const ids = ['one', 'two'];

	cases.push({
		id: 'T10-BASE-01:registry',
		pass:
			requiredResults(ids, [{ id: 'one', status: 'PASS' }]).some((r) => !r.pass) &&
			requiredResults(ids, [
				{ id: 'one', status: 'PASS' },
				{ id: 'one', status: 'PASS' },
				{ id: 'two', status: 'PASS' },
			]).some((r) => !r.pass) &&
			requiredResults(ids, [
				{ id: 'one', status: 'PASS' },
				{ id: 'two', status: 'IGNORED' },
			]).some((r) => !r.pass),
	});

	const before = await codeSnapshot(),
		path = join(root, 'tests', `p10-snapshot-${crypto.randomUUID()}.ts`);

	let changed = false,
		created = false;

	try {
		await writeFile(path, 'export const sourceStabilityControl = true;\n', { flag: 'wx' });
		created = true;
		changed = before.digest !== (await codeSnapshot()).digest;
	} finally {
		if (created) await unlink(path);
	}

	cases.push({ id: 'T10-BASE-02:source-change', pass: changed && before.digest === (await codeSnapshot()).digest });

	const m = createManifest('site', 1010, 'minio');

	assertOwnedLabels(labels(m.runId), m.runId);
	rejected = false;

	try {
		assertOwnedLabels(labels(crypto.randomUUID()), m.runId);
	} catch {
		rejected = true;
	}

	cases.push({ id: 'T10-BASE-02:manifest-identity', pass: rejected });

	const canary = 'synthetic-p10-canary-' + crypto.randomUUID();
	rejected = false;

	try {
		assertSecretOutputAbsent('prefix ' + canary, [canary]);
	} catch (error) {
		rejected = error instanceof Error && error.message === 'data_output_secret_leak' && !error.message.includes(canary);
	}

	cases.push({ id: 'T10-BASE-02:canary-positive', pass: rejected });
	assertSecretOutputAbsent('safe bounded evidence', [canary]);
	cases.push({ id: 'T10-BASE-02:canary-negative', pass: true });

	return cases;
}
