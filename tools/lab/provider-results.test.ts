import { test, expect } from 'bun:test';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { providerResults, resultExitCode } from './provider-results';

test('an explicit incomplete gate exit code cannot be hidden by a non-FAIL label', () => {
	expect(resultExitCode({ status: 'tests_passed', exitCode: 1 })).toBe(1);
	expect(resultExitCode({ status: 'INVALIDATED', exitCode: 1 })).toBe(1);
	expect(resultExitCode({ status: 'phase_gate_passed', exitCode: 0 })).toBe(0);
});

test('native child failure exits nonzero after preserving every report', async () => {
	const directory = await mkdtemp(join(tmpdir(), 'hydra-provider-result-'));

	try {
		const result = await providerResults(directory, 'synthetic', ['exit', 'fail', 'invalid', 'pending', 'good'], [], async (name) => {
			const child = Bun.spawn([process.execPath, join(import.meta.dir, 'test-fixtures/provider-child.ts'), name], {
				stdout      : 'pipe',
				stderr      : 'pipe',
				windowsHide : true,
			});
			const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

			return { out, err, code };
		});

		expect(resultExitCode(result)).toBe(1);
		expect(result.reports.map((r) => r.status)).toEqual(['FAIL', 'FAIL', 'FAIL', 'FAIL', 'PASS']);

		for (const r of result.reports) expect(JSON.parse(await readFile(join(directory, `P04-${r.name}.json`), 'utf8'))).toEqual(r);
		expect(JSON.parse(await readFile(join(directory, 'P04.json'), 'utf8'))).toEqual(result);

		const pass = await providerResults(directory, 'synthetic', ['good'], [], async () => ({
			out  : '{"status":"PASS","cleanup":"clean"}',
			err  : '',
			code : 0,
		}));

		expect(resultExitCode(pass)).toBe(0);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
