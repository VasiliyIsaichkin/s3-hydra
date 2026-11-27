import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { processEnv, run } from './p16-process.ts';
import { Observation, sha256, type Check, type Input } from './p16-result.ts';

async function tree(root: string, prefix = ''): Promise<Record<string, string>> {
	const files: Record<string, string> = {};

	for (const item of await readdir(join(root, prefix), { withFileTypes: true })) {
		const path = prefix + item.name;

		if (item.isDirectory()) Object.assign(files, await tree(root, path + '/'));
		else {
			assert(item.isFile());
			files[path] = sha256(await readFile(join(root, path)));
		}
	}

	return files;
}

export async function restic(check: Check, input: Input) {
	const directory = join(input.directory, 'restic');
	const data = join(directory, 'p16-tree');
	const restore = join(directory, 'restored');
	const target = input.siteOne;
	const env = {
		...processEnv(target, input.ca, join(directory, 'unused-cli-config'), 'default'),
		RESTIC_REPOSITORY : 's3:' + target.endpoint + '/' + target.bucket + '/p16-restic',
		RESTIC_PASSWORD   : randomUUID(),
	};
	const command = async (args: string[], cwd = directory) => {
		const result = await run([input.restic, '--cacert', input.ca, '--cache-dir', join(directory, 'cache'), ...args], cwd, env);

		if (result.exit !== 0) throw new Observation({ exit: result.exit });
		return result.stdout;
	};

	await mkdir(join(data, 'вложенные'), { recursive: true });
	await writeFile(join(data, 'README.txt'), 'p16 точное дерево восстановления\n');
	await writeFile(join(data, 'empty'), '');
	await writeFile(join(data, 'вложенные', 'пример + %.bin'), Buffer.from(Array.from({ length: 1024 * 29 + 7 }, (_, i) => i % 251)));

	await check('init', 'exit 0', async () => {
		await command(['init']);

		return { exit: 0 };
	});

	await check('backup', 'exit 0 and one snapshot of the owned fixture', async () => {
		await command(['backup', '--host', 'p16-local-fixture', 'p16-tree']);

		const snapshots = JSON.parse(await command(['snapshots', '--json'])) as { id: string }[];

		assert.equal(snapshots.length, 1);
		assert.match(snapshots[0].id, /^[0-9a-f]{64}$/);

		return { exit: 0, snapshots: snapshots.length };
	});

	await check('check-read-data', 'check --read-data exit 0', async () => {
		await command(['check', '--read-data']);

		return { exit: 0 };
	});

	await check('restore-sha256-tree', 'restore exit 0 and identical relative filenames and per-file SHA-256', async () => {
		const nodes = (await command(['ls', 'latest', '--json']))
			.trim()
			.split(/\r?\n/)
			.map((line) => JSON.parse(line) as { type?: string; name?: string; path?: string });
		const source = nodes.find((node) => node.type === 'dir' && node.name === 'p16-tree')?.path;

		assert(source?.startsWith('/'));
		await command(['restore', 'latest:' + source, '--target', restore, '--verify']);

		const before = await tree(data);
		const after = await tree(restore);

		assert.deepEqual(after, before);

		return { exit: 0, files: after };
	});
}
