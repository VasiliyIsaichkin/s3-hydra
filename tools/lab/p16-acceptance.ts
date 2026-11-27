import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { access, mkdir } from 'node:fs/promises';
import { join } from 'node:path';

import { recorder, type Case, type Input } from '../compat/p16-result';
import { cleanupEvidence, verifyCleanupAbsence } from './cleanup-evidence';
import { secrets } from './fixtures';
import { up } from './lifecycle';
import { binaries, labBase, root, type Manifest } from './model';
import { peerCleanupAbsent } from './p11-cleanup';
import { bootstrapPeer, PeerClient, setupPeer, type GeoFixture } from './p11-client';
import { resumeAutonomous, type AutonomousClient } from './p12-client';
import { policy } from './p12-conflicts';
import { sha256, writeProof } from './p14-proof';
import { geoClients } from './p16-geo';
import { cleanup, down } from './resources';
import { assertSecretOutputAbsent } from './secret-output';
import { readManifest } from './system';
import { codeSnapshot, exclusiveTest } from './test-guard';

const expected = { data: 108, offline: 4, online: 2, versions: 12 };
type ClientPhase = keyof typeof expected;
type RunPhase = (name: ClientPhase, mode?: string) => Promise<void>;

async function snapshot() {
	const base = await codeSnapshot();
	const files = { ...base.files };

	for await (const child of new Bun.Glob('p16-*.ts').scan({ cwd: join(root, 'tools/compat') }))
		files['tools/compat/' + child] = await sha256(join(root, 'tools/compat', child));

	for (const child of ['package.json', 'package-lock.json', 'tsconfig.json'])
		files['tools/compat/' + child] = await sha256(join(root, 'tools/compat', child));

	return {
		files,
		digest: createHash('sha256')
			.update(JSON.stringify(Object.entries(files).sort()))
			.digest('hex'),
	};
}

async function clean(m: Manifest) {
	try {
		const proof = await cleanupEvidence(await readManifest(m.runId), [...PeerClient.canaries]);

		return proof.verified && (await peerCleanupAbsent(m));
	} catch (failure) {
		const current = await readManifest(m.runId).catch(() => null);

		if (current) {
			if (current.status !== 'stopped') await down(current);

			const removed = await cleanup(await readManifest(m.runId), true);

			await verifyCleanupAbsence(current, removed);
		}

		throw failure;
	}
}

function setupClientProcess(directory: string) {
	const node = Bun.which('node');

	assert(node, 'P16 Node executable required');

	const options = {
		directory,
		aws    : process.env.HYDRA_P16_AWS || Bun.which('aws') || join(root, '.local/bin/p16-aws/portable/Amazon/AWSCLIV2/aws.exe'),
		restic : process.env.HYDRA_P16_RESTIC || Bun.which('restic') || join(root, '.local/bin/p16-restic/restic_0.20.0_windows_amd64.exe'),
	};

	async function child(phase: string, input: typeof options | Input, path?: string) {
		const env = Object.fromEntries(['PATH', 'SystemRoot', 'WINDIR', 'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA'].map((key) => [key, process.env[key]]));
		const processHandle = Bun.spawn([node!, join(root, 'tools/compat/p16-main.ts'), phase, ...(path ? [path] : [])], {
			cwd         : input.directory,
			env         : { ...env, ...('ca' in input ? { NODE_EXTRA_CA_CERTS: input.ca } : {}) },
			stdin       : new Blob([JSON.stringify(input)]),
			stdout      : 'pipe',
			stderr      : 'ignore',
			windowsHide : true,
			timeout     : 12 * 60 * 1000,
		});
		const [stdout, status] = await Promise.all([new Response(processHandle.stdout).text(), processHandle.exited]);

		assert.equal(status, 0, 'P16 child failed: ' + phase);

		if ('ca' in input)
			assertSecretOutputAbsent(stdout, [
				input.siteOne.accessKeyId,
				input.siteOne.secretAccessKey,
				input.native.accessKeyId,
				input.native.secretAccessKey,
			]);

		return JSON.parse(stdout) as { result: Case[]; versions?: Record<string, string> };
	}

	return { options, child };
}

export async function acceptanceP16(seed: number) {
	const acceptanceId = crypto.randomUUID();
	const directory = join(root, '.local/results', acceptanceId);
	const path = join(directory, 'P16.json');

	return exclusiveTest(join(root, '.local/data-tests.lock'), acceptanceId, async () => {
		await mkdir(directory, { recursive: true });

		const before = await snapshot();
		const binary = await sha256(binaries.hydra);

		await writeProof(join(directory, 'source-snapshot.json'), before);

		const evidence: Case[] = [];
		const check = recorder(evidence, 'lab');

		let versions: Record<string, string> | undefined;

		const runs: { runId: string; name: string; cleaned: boolean }[] = [];
		const { options, child } = setupClientProcess(directory);

		await check('client-versions', 'exact AWS CLI, Node SDK and restic versions', async () => {
			versions = (await child('probe', options)).versions;

			assert(versions);
			console.log(JSON.stringify({ P16: 'client-versions', versions }));

			return versions;
		});

		async function onOwnedFixture(name: string, suite: (client: AutonomousClient, fixture: GeoFixture, phase: RunPhase) => Promise<void>) {
			let manifest: Manifest | undefined;

			PeerClient.canaries.clear();

			await check(name + '-fixture', 'exclusive fresh geo fixture with MinIO and Hydra own keys', async () => {
				assert(versions);
				await assert.rejects(access(join(labBase, 'active.json')), { code: 'ENOENT' });

				const m = await up('geo', seed, undefined, 'minio', {}, (created) => {
					manifest = created;
				});
				const fixture = await setupPeer(await bootstrapPeer(m));
				const { client } = await resumeAutonomous(m);
				const key = await secrets(m);

				assert(key.s3Access && key.s3Secret);

				const native = { endpoint: m.sources[0].origin, accessKeyId: key.s3Access, secretAccessKey: key.s3Secret };
				const logical = { bucket: fixture.name, ...fixture.pair };
				const input: Input = {
					...options,
					directory  : join(m.directory, 'private'),
					ca         : join(m.directory, 'private/ca.crt'),
					siteOne    : { ...logical, endpoint: 'https://localhost:' + m.ports.s3Lb },
					siteTwo    : { ...logical, endpoint: 'https://localhost:' + m.ports.s3TwoLb },
					native     : { ...native, bucket: 'p16-native-version' },
					nativeLock : { ...native, bucket: 'p16-native-lock' },
				};

				await suite(client, fixture, async (phase, mode) => {
					console.log(JSON.stringify({ P16: phase, mode, runId: m.runId }));

					const { result } = await child(phase, input, mode);

					assert.equal(result.length, expected[phase]);
					assert.equal(new Set([...evidence, ...result].map((item) => item.id)).size, evidence.length + result.length);
					evidence.push(...result);
					await writeProof(join(directory, [phase, mode].filter(Boolean).join('-') + '.json'), result);
					console.log(JSON.stringify({ P16: phase, mode, cases: result.length, passed: result.filter((item) => item.pass).length }));
				});

				return { runId: m.runId };
			});

			if (manifest) {
				const run = { runId: manifest.runId, name, cleaned: false };

				runs.push(run);

				await check(name + '-cleanup', 'owned processes, directory and labeled resources absent', async () => {
					run.cleaned = await clean(manifest!);

					assert(run.cleaned);

					return run;
				});
			}
		}

		await onOwnedFixture('unversioned', async (client, _fixture, phase) => {
			await check('data', '108 observations across both CLI and SDK checksum modes and restic', async () => {
				await phase('data');

				return { cases: expected.data };
			});

			await geoClients(client, check, phase, 'partition');
			await geoClients(client, check, phase, 'journal');
		});

		await onOwnedFixture('versioned', async (client, fixture, phase) => {
			await check('when-versioned', 'management enables versioning on the owned pair, 12 observations', async () => {
				await policy(client, fixture, { conflictMode: 'primary_site', versioningMode: 'enabled' });
				await phase('versions');

				return { cases: expected.versions };
			});
		});

		const guards = {
			cleanup      : runs.length === 2 && runs.every((run) => run.cleaned),
			sourceStable : before.digest === (await snapshot()).digest,
			binaryStable : binary === (await sha256(binaries.hydra)),
		};
		const passed = !!versions && Object.values(guards).every(Boolean) && evidence.every((item) => item.pass);
		const status = passed ? 'phase_gate_passed' : 'FAIL';
		const failed = evidence.filter((item) => !item.pass).map((item) => item.id);

		await writeProof(path, { acceptanceId, runs, status, versions, source: before.digest, binary, guards, evidence });

		return { acceptanceId, path, status, failed, exitCode: passed ? 0 : 1 };
	});
}
