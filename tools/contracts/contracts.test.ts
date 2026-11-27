import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

import { generateTypes } from './generate.ts';
import { validateOpenApi } from './openapi.ts';

const canonical = resolve('docs/contracts/management.openapi.yaml');

describe('полные контракты P00', () => {
	test('генератор получает DTO из канонического контракта воспроизводимо', async () => {
		const first = await generateTypes(canonical);

		expect(first).toContain('export interface paths');
		expect(first).toContain('ReadOnlyEventEnvelope');
		expect(await generateTypes(canonical)).toBe(first);
	});

	test('валидатор отклоняет сломанную ссылку', async () => {
		const directory = mkdtempSync(join(tmpdir(), 'hydra-p00-openapi-'));

		try {
			const file = join(directory, 'invalid.yaml');
			const source = await Bun.file(canonical).text();

			await Bun.write(file, source.replace('#/components/schemas/LoginRequest', '#/components/schemas/DoesNotExist'));

			const result = await validateOpenApi(file);

			expect(result.errors).toBeGreaterThan(0);
			expect(result.problems.some((problem) => problem.ruleId === 'no-unresolved-refs')).toBe(true);
		} finally {
			rmSync(directory, { recursive: true, force: true });
		}
	}, 30000);
});
