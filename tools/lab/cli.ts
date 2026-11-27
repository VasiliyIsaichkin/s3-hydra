import { copyFile, mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { acceptance } from './acceptance';
import { parseArgs } from './args';
import { dataChecks } from './data-test';
import { doctor } from './doctor';
import { up } from './lifecycle';
import { liveChecks } from './live';
import { root } from './model';
import { acceptanceP10 } from './p10-acceptance';
import { acceptanceP11 } from './p11-acceptance';
import { acceptanceP12 } from './p12-acceptance';
import { acceptanceP13 } from './p13-acceptance';
import { acceptanceP14 } from './p14-acceptance';
import { resultExitCode } from './provider-results';
import { providerChecks } from './providers';
import { cleanup, down } from './resources';
import { securityChecks } from './security-test';
import { stateChecks } from './state-test';
import { readManifest } from './system';

async function main(): Promise<unknown> {
	const args = parseArgs(process.argv.slice(2));

	if (args.suite === 'acceptance') {
		if (args.stage === 'P16') return (await import('./p16-acceptance')).acceptanceP16(args.seed);
		if (args.stage === 'P15') return (await import('./p15-acceptance')).acceptanceP15(args.seed);
		if (args.stage === 'P14') return acceptanceP14(args.seed);
		if (args.stage === 'P13') return acceptanceP13(args.seed);
		if (args.stage === 'P12') return acceptanceP12(args.seed);
		if (args.stage === 'P11') return acceptanceP11(args.seed);
		if (args.stage === 'P08' || args.stage === 'P09') return acceptance(args.seed, args.stage);
		return acceptanceP10(args.seed);
	}

	if (args.command === 'doctor') return doctor();
	if (args.command === 'up') {
		if (args.profile === 'providers') throw new Error('profile_unavailable');
		return up(args.profile ?? 'smoke', args.seed, args.runId, args.fixture, { instances: args.instances });
	}

	if (args.command === 'report' && args.runId) {
		if (!/^[0-9a-f-]{36}$/.test(args.runId)) throw new Error('ownership_invalid_run_id');
		return JSON.parse(await readFile(join(root, '.local/results', args.runId, `${args.stage}.json`), 'utf8'));
	}

	const manifest = await readManifest(args.runId);

	if (args.profile && args.profile !== 'providers' && args.profile !== manifest.profile) throw new Error('profile_manifest_mismatch');
	if (args.command === 'test') {
		if (manifest.geo && !['P11', 'P12', 'P13', 'P14', 'P15'].includes(args.stage)) throw new Error('geo_requires_peer_stage');
		if (['P11', 'P12', 'P13', 'P14', 'P15'].includes(args.stage)) throw new Error(args.stage + '_requires_fresh_acceptance');
		if (args.seedProvided && args.seed !== manifest.seed) throw new Error('seed_manifest_mismatch');
		if (manifest.status !== 'running') throw new Error('test_requires_up');
		if (args.stage === 'P04') {
			if (args.profile !== 'providers') throw new Error('P04_requires_providers_profile');
			return providerChecks(manifest);
		}

		if (args.stage === 'P05') return dataChecks(manifest);
		if (args.stage === 'P06') return dataChecks(manifest, 's06_fanout');
		if (args.stage === 'P07') return dataChecks(manifest, 's07_versions_mutations');
		if (args.stage === 'P08') return dataChecks(manifest, 's08_multipart');
		if (args.stage === 'P09') return dataChecks(manifest, 's09_observation');
		if (args.stage === 'P10') return dataChecks(manifest, manifest.profile === 'pg-ha' ? 's10_pg_ha' : 's10_multiinstance');
		return args.stage === 'P03' ? securityChecks(manifest) : args.stage === 'P02' ? stateChecks(manifest) : liveChecks(manifest);
	}

	if (args.command === 'report') return JSON.parse(await readFile(join(root, '.local/results', manifest.runId, `${args.stage}.json`), 'utf8'));
	if (args.command === 'down') {
		await down(manifest);

		return { runId: manifest.runId, status: 'stopped', dataPreserved: true };
	}

	const directory = join(root, '.local/results', manifest.runId);

	if (args.apply) {
		await mkdir(directory, { recursive: true });
		await copyFile(join(manifest.directory, 'manifest.json'), join(directory, 'manifest.final.json'));

		for (const name of ['doctor.json', 'caddy-global.before.json', 'caddy-global.after.json', 'caddy.log', 'coordinator.log'])
			try {
				await copyFile(join(manifest.directory, name), join(directory, name));
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
			}
	}

	const result = await cleanup(manifest, args.apply);

	if (args.apply) await writeFile(join(directory, 'cleanup.json'), JSON.stringify(result, null, 2) + '\n');
	return result;
}

if (import.meta.main) {
	try {
		const result = await main();

		console.log(JSON.stringify(result, null, 2));
		process.exitCode = resultExitCode(result);
	} catch (error) {
		console.error(JSON.stringify({ status: 'FAIL', error: error instanceof Error ? error.message : 'lab_failed' }));
		process.exitCode = 1;
	}
}
