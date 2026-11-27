import { createHash } from 'node:crypto';
import { open, rm } from 'node:fs/promises';

import { root } from './model';

export async function exclusiveTest<T>(path: string, runId: string, work: () => Promise<T>): Promise<T> {
	const handle = await open(path, 'wx').catch(() => {
		throw new Error('data_test_locked: проверьте владельца существующего lock; параллельный runner запрещён');
	});

	try {
		await handle.writeFile(JSON.stringify({ pid: process.pid, executable: process.execPath, startedAt: new Date().toISOString(), runId }));

		return await work();
	} finally {
		await handle.close();
		await rm(path);
	}
}

export async function codeSnapshot(): Promise<{ digest: string; files: Record<string, string> }> {
	const paths = new Set<string>();

	for (const directory of ['src', 'tests', 'migrations', 'tools/lab', 'tools/formatter/src', 'tools/contracts', 'checks/docs', 'docs/contracts', 'ui']) {
		for await (const path of new Bun.Glob('**/*').scan({ cwd: `${root}/${directory}`, onlyFiles: true })) {
			const normalized = path.replaceAll('\\', '/');

			if (normalized.split('/').includes('node_modules') || (directory === 'ui' && normalized.startsWith('dist/'))) continue;
			if (/\.(rs|ts|sql|yaml|json|proto|vue|css|html)$/.test(path)) paths.add(`${directory}/${normalized}`);
		}
	}

	for (const path of [
		'build.rs',
		'build_ui.rs',
		'Cargo.toml',
		'Cargo.lock',
		'rust-toolchain.toml',
		'rustfmt.toml',
		'.editorconfig',
		'bun.lock',
		'package.json',
		'tools/formatter/package.json',
		'tsconfig.json',
	])
		paths.add(path);

	const files: Record<string, string> = {};

	for (const path of [...paths].sort())
		files[path] = createHash('sha256')
			.update(new Uint8Array(await Bun.file(`${root}/${path}`).arrayBuffer()))
			.digest('hex');

	return { digest: createHash('sha256').update(JSON.stringify(files)).digest('hex'), files };
}
