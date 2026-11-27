import { expect, test } from 'bun:test';
import { mkdtemp, readFile, rm, rmdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { collectProgress } from './data-progress';

test('partial progress persists only allowlisted static IDs and never raw canaries', async () => {
	const dir = await mkdtemp(join(tmpdir(), 'hydra-progress-'));
	const path = join(dir, 'progress.json');
	const lines =
		'test module::case ... p10_evidence: ' +
		JSON.stringify({
			variants: [
				{ id: 'T10-CASE:known', pass: true, secret: 'synthetic-output-canary' },
				{ id: 'credential-canary', pass: true },
				{ id: 'T10-CASE:failed', pass: false },
			],
		}) +
		'\n';
	const stream = new ReadableStream<Uint8Array>({
		start(c) {
			for (const part of [lines.slice(0, 44), lines.slice(44, 65), lines.slice(65)]) c.enqueue(new TextEncoder().encode(part));
			c.close();
		},
	});

	try {
		expect(await collectProgress(stream, path, new Set(['T10-CASE:known', 'T10-CASE:failed']))).toBe(lines);

		const saved = await readFile(path, 'utf8');

		expect(saved).not.toContain('canary');
		expect(JSON.parse(saved).completedVariants).toEqual(['T10-CASE:known']);
	} finally {
		await rm(path, { force: true });
		await rmdir(dir);
	}
});

test('optional progress IO failure still drains and returns all child output', async () => {
	const dir = await mkdtemp(join(tmpdir(), 'hydra-progress-'));
	const raw = 'p10_evidence: ' + JSON.stringify({ variants: [{ id: 'T10-CASE:known', pass: true }] }) + '\n';
	const stream = new ReadableStream<Uint8Array>({
		start(c) {
			c.enqueue(new TextEncoder().encode(raw));
			c.close();
		},
	});

	try {
		expect(await collectProgress(stream, join(dir, 'missing', 'progress.json'), new Set(['T10-CASE:known']))).toBe(raw);
	} finally {
		await rmdir(dir);
	}
});
