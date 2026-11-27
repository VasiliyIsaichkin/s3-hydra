import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';

import { multipart } from './p16-multipart.ts';
import { objects } from './p16-objects.ts';
import { cliDriver, run } from './p16-process.ts';
import { restic } from './p16-restic.ts';
import { expectedHash, expectReply, recorder, type Case, type Input, type Target } from './p16-result.ts';
import { sdkDriver } from './p16-sdk.ts';
import { cliStreaming, sdkStreaming } from './p16-streaming.ts';
import { nativeControls, versions } from './p16-versions.ts';

const modes = ['default', 'when_required'] as const;
const require = createRequire(import.meta.url);
const dependencies = ['@aws-sdk/client-s3', '@aws-sdk/s3-request-presigner'];

async function tools(input: Pick<Input, 'aws' | 'restic' | 'directory'>) {
	assert.equal(process.release.name, 'node');
	assert(!process.versions.bun);

	const sdk = dependencies.map((name) => (require(name + '/package.json') as { version: string }).version);
	const aws = await run([input.aws, '--version'], input.directory);
	const restic = await run([input.restic, 'version'], input.directory);

	assert.deepEqual(sdk, ['3.1178.0', '3.1178.0']);
	assert.equal(aws.exit, 0);
	assert.equal(restic.exit, 0);
	assert.match((aws.stdout || aws.stderr).trim(), /^aws-cli\/2\.42\.4\s/);
	assert.match(restic.stdout.trim(), /^restic 0\.20\.0\s/);

	return { node: process.version, sdk: sdk[0], presigner: sdk[1], aws: '2.42.4', restic: '0.20.0' };
}

async function clientData(result: Case[], input: Input, name: 'cli' | 'sdk') {
	for (const mode of modes) {
		const check = recorder(result, name + ':' + mode);
		const prefix = 'p16/' + name + '/' + mode + '/';

		if (name === 'cli') {
			const directory = join(input.directory, 'cli-' + mode);

			await mkdir(directory, { recursive: true });

			const driver = await cliDriver({ ...input, directory }, input.siteOne, mode);

			await objects(check, driver.call, input.siteOne.bucket, prefix + 'objects/', mode);
			await multipart(check, driver.call, input.siteOne.bucket, prefix + 'multipart/');
			await cliStreaming(check, input, mode, directory, driver);
		} else {
			const driver = sdkDriver(input.siteOne, mode);

			try {
				await objects(check, driver.call, input.siteOne.bucket, prefix + 'objects/', mode);
				await multipart(check, driver.call, input.siteOne.bucket, prefix + 'multipart/');
				await sdkStreaming(check, input, mode, driver);
			} finally {
				driver.close();
			}
		}
	}
}

async function versionForms(result: Case[], input: Input) {
	const mode = 'when_required';
	const cli = await cliDriver(input, input.siteOne, mode);
	const sdk = sdkDriver(input.siteOne, mode);
	const nativeCli = await cliDriver(input, input.native, mode);
	const nativeSdk = sdkDriver(input.native, mode);
	const Bucket = input.siteOne.bucket;

	try {
		await versions(recorder(result, 'cli:versioned'), cli.call, Bucket, 'cli');
		await versions(recorder(result, 'sdk:versioned'), sdk.call, Bucket, 'sdk');

		for (const [name, call, native] of [
			['cli', cli.call, nativeCli.call],
			['sdk', sdk.call, nativeSdk.call],
		] as const) {
			await nativeControls(
				recorder(result, name + ':versioned'),
				call,
				native,
				native,
				Bucket,
				input.native.bucket + '-' + name,
				input.nativeLock.bucket + '-' + name,
			);
		}
	} finally {
		sdk.close();
		nativeSdk.close();
	}
}

async function geography(result: Case[], input: Input, phase: 'offline' | 'online', path: 'partition' | 'journal') {
	const cli = await cliDriver(input, input.siteOne, 'default');
	const sdk = sdkDriver(input.siteTwo, 'when_required');
	const call = [cli.call, sdk.call];
	const clients = ['cli', 'sdk'];
	const checks = clients.map((name) => recorder(result, 'geo:' + path + ':' + name));
	const prefix = 'p16/geo/' + path + '/';
	const inputs = clients.map((name) => ({
		Bucket : input.siteOne.bucket,
		Key    : prefix + name + '/разрыв + %.bin',
		bytes  : Buffer.from('P16 ' + path + ' autonomous ' + name),
	}));

	try {
		for (const i of [0, 1] as const) {
			const { bytes, ...item } = inputs[i];
			const other = i === 0 ? 1 : 0;

			if (phase === 'offline') {
				await checks[i]('local-write', 'new object readable locally during WAN partition', async () => {
					expectReply(await call[i]('put-object', item, bytes), 200);

					return { sha256: expectedHash(await call[i]('get-object', item), bytes) };
				});

				await checks[other]('remote-invisible', 'peer still returns NoSuchKey before WAN routes are restored', async () => {
					expectReply(await call[other]('get-object', item), 404, 'NoSuchKey');

					return { status: 404 };
				});
			} else {
				await checks[other]('remote-after-rejoin', 'other client reads the exact SHA-256 after rejoin', async () => ({
					sha256: expectedHash(await call[other]('get-object', item), bytes),
				}));
			}
		}
	} finally {
		sdk.close();
	}
}

function owned(target: Target) {
	assert(/^https:\/\/localhost:[1-9]\d{0,4}$/.test(target.endpoint), 'own loopback target required');
	assert(/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(target.bucket));
	assert(target.accessKeyId && target.secretAccessKey);
}

async function main() {
	const chunks: Buffer[] = [];

	for await (const chunk of process.stdin) chunks.push(chunk as Buffer);

	const input = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Input;

	const phase = process.argv[2];
	const path = process.argv[3];
	const result: Case[] = [];

	if (phase === 'probe') return { versions: await tools(input), result };
	for (const target of [input.siteOne, input.siteTwo, input.native, input.nativeLock]) owned(target);
	if (phase === 'data') {
		await Promise.all([clientData(result, input, 'cli'), clientData(result, input, 'sdk')]);
		await restic(recorder(result, 'restic'), input);
	} else if (phase === 'versions') {
		await versionForms(result, input);
	} else {
		assert((phase === 'offline' || phase === 'online') && (path === 'partition' || path === 'journal'));
		await geography(result, input, phase, path);
	}

	return { result: result.sort((a, b) => a.id.localeCompare(b.id)) };
}

try {
	console.log(JSON.stringify(await main()));
} catch {
	console.error('P16_NODE_HARNESS_FAILED');
	process.exitCode = 1;
}
