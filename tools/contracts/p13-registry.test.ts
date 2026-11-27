import { expect, test } from 'bun:test';
import { join } from 'node:path';

const root = join(import.meta.dir, '../..');

test('every P13 Rust proof names a compiled test', async () => {
	const child = Bun.spawn(['cargo', 'test', '--locked', '--test', 's13_recovery', '--', '--list'], {
		cwd         : root,
		stdout      : 'pipe',
		stderr      : 'pipe',
		windowsHide : true,
	});
	const [out, err, exit] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

	expect(exit, err).toBe(0);

	const names = new Set(
		out
			.split(/\r?\n/)
			.filter((line) => line.endsWith(': test'))
			.map((line) => 'RUST:' + line.slice(0, -6)),
	);
	const registry = (await Bun.file(join(root, 'docs/contracts/P13-acceptance-cases.json')).json()) as { proofs: Record<string, string[]> };
	const required = new Set(
		Object.values(registry.proofs)
			.flat()
			.filter((id) => id.startsWith('RUST:')),
	);

	expect(names.size).toBeGreaterThan(0);

	for (const id of required) expect(names.has(id), id).toBe(true);
}, 120000);
