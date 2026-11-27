import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { root } from './model';
import { dependencyPolicy } from './p10-dependencies';
import { codeSnapshot } from './test-guard';
import type { CaseResult } from './acceptance-gate';

export async function p10Static(directory: string): Promise<CaseResult[]> {
	const commands = [
		['cargo', 'fmt', '--all', '--', '--check'],
		['cargo', 'clippy', '--locked', '--all-targets', '--', '-D', 'warnings'],
		...['format:ts:check', 'check:types', 'check:generated', 'check:openapi', 'check:docs', 'check:dependencies'].map((s) => ['bun', 'run', s]),
		['bun', 'test', 'tools/lab', 'tools/contracts', 'checks/docs'],
	];
	const cases: CaseResult[] = [];

	for (let index = 0; index < commands.length; index++) {
		const command = commands[index];
		const child = Bun.spawn(command, { cwd: root, stdout: 'pipe', stderr: 'pipe', windowsHide: true, timeout: 600000 });
		const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

		await writeFile(join(directory, `static-${index}.txt`), out + '\n' + err + `\nexit=${code}\n`);
		cases.push({ id: `STATIC:${command.join(' ')}`, pass: code === 0 });
	}

	const dependencies = await dependencyPolicy();

	await writeFile(join(directory, 'dependency-policy.json'), JSON.stringify(dependencies, null, 2));
	cases.push({ id: 'DEPENDENCIES', pass: dependencies.pass, details: dependencies });

	const fallow = join(process.env.APPDATA ?? '', 'npm/node_modules/fallow/bin/fallow');
	const child = Bun.spawn(['node', fallow, 'health', '--root', 'tools/lab', '--no-cache', '--threads', '2', '--format', 'json', '--quiet', '--explain'], {
		cwd         : root,
		stdout      : 'pipe',
		stderr      : 'pipe',
		timeout     : 600000,
		windowsHide : true,
	});
	const [raw, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

	await writeFile(join(directory, 'fallow-health.json'), raw);
	await writeFile(join(directory, 'fallow-stderr.txt'), err);

	const analysis = JSON.parse(raw) as { kind?: string; findings?: unknown[] };

	cases.push({
		id      : 'FALLOW',
		pass    : [0, 1].includes(code) && analysis.kind === 'health' && Array.isArray(analysis.findings),
		details : { findings: analysis.findings?.length, mode: 'static_estimated; findings reviewed in whole-change review, no autofix' },
	});

	const preserved = JSON.parse(await readFile(join(root, 'docs/decisions/2026-10-27-PRESERVED-FILES.json'), 'utf8')) as {
		files: { path: string; sha256: string }[];
	};
	const actual = await Promise.all(
		preserved.files.map(async (f) => ({
			path: f.path,
			pass:
				createHash('sha256')
					.update(await readFile(join(root, f.path)))
					.digest('hex') === f.sha256,
		})),
	);

	await writeFile(join(directory, 'historical-files.json'), JSON.stringify(actual, null, 2));
	cases.push({ id: 'HISTORICAL', pass: actual.length === 19 && actual.every((f) => f.pass) });

	const baseline = JSON.parse(await readFile(join(root, '.local/reviews/P10/2026-11-01-baseline.json'), 'utf8')) as {
		snapshot: { files: Record<string, string> };
	};
	const current = await codeSnapshot();
	const protectedFiles = Object.entries(baseline.snapshot.files)
		.filter(([path]) => path.startsWith('migrations/') || /(^|\/)(Cargo\.(toml|lock)|bun\.lock|package\.json|rust-toolchain\.toml)$/.test(path))
		.map(([path, sha256]) => ({ path, sha256, pass: current.files[path] === sha256 }));

	await writeFile(join(directory, 'protected-files.json'), JSON.stringify(protectedFiles, null, 2));
	cases.push({ id: 'PROTECTED', pass: protectedFiles.length >= 40 && protectedFiles.every((f) => f.pass) });
	cases.push({ id: 'STATIC', pass: cases.every((c) => c.pass) });

	return cases;
}
