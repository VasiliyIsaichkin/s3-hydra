import { expect, test } from 'bun:test';
import { mkdtemp, readFile, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { atomicReplace, atomicWrite } from './atomic';

test('temporary Windows sharing violation preserves old manifest then atomically replaces it', async () => {
	const directory = await mkdtemp(join(tmpdir(), 'hydra-atomic-'));

	try {
		const source = join(directory, 'new');
		const target = join(directory, 'manifest');

		await writeFile(source, 'new-state');
		await writeFile(target, 'old-state');

		let attempts = 0;

		await atomicReplace(source, target, async (from, to) => {
			if (++attempts < 3) {
				expect(await readFile(target, 'utf8')).toBe('old-state');

				throw Object.assign(new Error('sharing violation'), { code: 'EPERM' });
			}

			await rename(from, to);
		});

		expect(await readFile(target, 'utf8')).toBe('new-state');
		expect(attempts).toBe(3);
	} finally {
		await rm(directory, { recursive: true });
	}
});

test('non-sharing filesystem errors are not retried', async () => {
	let attempts = 0;

	await expect(
		atomicReplace('unused', 'unused', async () => {
			attempts++;

			throw Object.assign(new Error('missing'), { code: 'ENOENT' });
		}),
	).rejects.toThrow('missing');

	expect(attempts).toBe(1);
});

test('concurrent manifest writers preserve invocation order and clean unique temporaries', async () => {
	const directory = await mkdtemp(join(tmpdir(), 'hydra-writers-'));

	try {
		const target = join(directory, 'manifest');
		const temporary = new Set<string>();

		await Promise.all(
			Array.from({ length: 20 }, (_, n) =>
				atomicWrite(target, String(n), async (source, destination) => {
					temporary.add(String(source));
					await rename(source, destination);
				}),
			),
		);

		expect(await readFile(target, 'utf8')).toBe('19');
		expect(temporary.size).toBe(20);
		expect(await readdir(directory)).toEqual(['manifest']);

		let attempts = 0;

		await expect(
			atomicWrite(target, 'never', async () => {
				attempts++;

				throw Object.assign(new Error('locked'), { code: 'EBUSY' });
			}),
		).rejects.toThrow('locked');

		expect(attempts).toBe(6);
		expect(await readFile(target, 'utf8')).toBe('19');
		expect(await readdir(directory)).toEqual(['manifest']);
	} finally {
		await rm(directory, { recursive: true });
	}
});
