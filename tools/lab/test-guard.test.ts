import { expect, test } from 'bun:test';
import { mkdtemp, rmdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { exclusiveTest, codeSnapshot } from './test-guard';

test('code provenance includes Rust, SQL and TS implementation files', async () => {
	const snapshot = await codeSnapshot();

	for (const path of [
		'build.rs',
		'src/objects/put.rs',
		'tests/s05/recovery.rs',
		'migrations/010_data_path.sql',
		'tools/lab/data-test.ts',
		'checks/docs/validate.ts',
		'tools/contracts/generate.ts',
		'docs/contracts/replication.proto',
	]) {
		expect(snapshot.files[path]).toMatch(/^[a-f0-9]{64}$/);
	}

	expect(Object.keys(snapshot.files).length).toBeGreaterThan(100);
	expect(Object.keys(snapshot.files).some((path) => path.split('/').includes('node_modules'))).toBe(false);
});

test('second data runner cannot enter lifecycle while first owns the lock', async () => {
	const directory = await mkdtemp(join(tmpdir(), 'hydra-test-lock-'));
	const path = join(directory, 'lock');

	let release!: () => void;

	const pause = new Promise<void>((resolve) => {
		release = resolve;
	});

	let entered!: () => void;

	const started = new Promise<void>((resolve) => {
		entered = resolve;
	});
	const first = exclusiveTest(path, 'first', async () => {
		entered();
		await pause;

		return 'done';
	});

	try {
		await started;

		let secondEntered = false;

		await expect(
			exclusiveTest(path, 'second', async () => {
				secondEntered = true;
			}),
		).rejects.toThrow('data_test_locked');

		expect(secondEntered).toBe(false);
		release();
		expect(await first).toBe('done');

		await expect(
			exclusiveTest(path, 'failure', async () => {
				throw new Error('expected-test-error');
			}),
		).rejects.toThrow('expected-test-error');

		expect(await exclusiveTest(path, 'retry', async () => 'available')).toBe('available');
	} finally {
		release();
		await first;
		await rmdir(directory);
	}
});
