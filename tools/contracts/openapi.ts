import { resolve } from 'node:path';

export type Problem = { ruleId: string; severity: string; message: string };
export type Validation = { errors: number; warnings: number; problems: Problem[] };

export async function validateOpenApi(path: string): Promise<Validation> {
	const result = Bun.spawnSync(['node', resolve('node_modules/@redocly/cli/bin/cli.js'), 'lint', resolve(path), '--format', 'json'], {
		stdout : 'pipe',
		stderr : 'pipe',
	});
	const output = JSON.parse(new TextDecoder().decode(result.stdout)) as {
		totals   : { errors: number; warnings: number };
		problems : Problem[];
	};

	if (result.exitCode !== 0 && output.totals.errors === 0) {
		throw new Error('OpenAPI validator did not complete');
	}

	return { ...output.totals, problems: output.problems };
}

if (import.meta.main) {
	const result = await validateOpenApi(process.argv[2] ?? 'docs/contracts/management.openapi.yaml');

	console.log(JSON.stringify(result, null, 2));
	process.exitCode = result.errors === 0 ? 0 : 1;
}
