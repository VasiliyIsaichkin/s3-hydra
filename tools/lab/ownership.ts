import { lstat, realpath, readdir } from 'node:fs/promises';
import { join, resolve, parse } from 'node:path';

import { owner, type Identity } from './model';

const samePath = (a: string, b: string) => resolve(a).toLowerCase() === resolve(b).toLowerCase();

export function assertOwnedLabels(labels: Record<string, string>, run: string): void {
	if (labels['s3-hydra.lab.owner'] !== owner || labels['s3-hydra.lab.run'] !== run) throw new Error('ownership_labels_mismatch');
}

export function assertProcessIdentity(expected: Identity, actual: Identity): void {
	if (expected.pid !== actual.pid || expected.startedAt !== actual.startedAt || !samePath(expected.executable, actual.executable))
		throw new Error('ownership_process_mismatch');
}

export function isReusedPid(expected: Identity, actual: Identity): boolean {
	const before = Date.parse(expected.startedAt),
		after = Date.parse(actual.startedAt);

	return expected.pid === actual.pid && Number.isFinite(before) && Number.isFinite(after) && after > before;
}

async function noLinks(path: string, recursive: boolean): Promise<void> {
	const stats = await lstat(path);

	if (stats.isSymbolicLink() || !samePath(path, await realpath(path))) throw new Error('ownership_reparse_path');
	if (recursive && stats.isDirectory()) for (const entry of await readdir(path)) await noLinks(join(path, entry), true);
}

export async function safeRunPath(base: string, run: string, recursive = false): Promise<string> {
	if (!/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(run)) throw new Error('ownership_invalid_run_id');

	const absolute = resolve(base);

	let ancestor = absolute;

	for (;;) {
		await noLinks(ancestor, false);

		const parent = resolve(ancestor, '..');

		if (parent === ancestor || ancestor === parse(absolute).root) break;
		ancestor = parent;
	}

	const directory = join(absolute, run);

	await noLinks(directory, recursive);

	return directory;
}
