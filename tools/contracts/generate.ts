import { mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

import openapiTS, { astToString } from 'openapi-typescript';

export async function generateTypes(path: string): Promise<string> {
	const nodes = await openapiTS(pathToFileURL(resolve(path)), { alphabetize: true });

	return '// Generated from docs/contracts/management.openapi.yaml; do not edit.\n' + astToString(nodes);
}

if (import.meta.main) {
	const output = resolve('ui/generated/management.d.ts');
	const generated = await generateTypes('docs/contracts/management.openapi.yaml');

	if (process.argv.includes('--check')) {
		if (!(await Bun.file(output).exists()) || (await Bun.file(output).text()) !== generated) {
			throw new Error('Generated DTO differs; run bun run generate:types');
		}

		console.log('Generated DTO: byte comparison PASS');
	} else {
		mkdirSync(dirname(output), { recursive: true });
		await Bun.write(output, generated);
		console.log('Generated DTO written');
	}
}
