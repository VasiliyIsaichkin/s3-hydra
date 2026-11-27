import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';

import { root } from './model';
import { p14Dependencies } from './p14-dependencies';
import { recordCommand, sha256, writeProof } from './p14-proof';
import { codeSnapshot } from './test-guard';

const reviewRoot = join(root, '.local/reviews/P14');
const commands = [
	['cargo', 'fmt', '--all', '--', '--check'],
	['cargo', 'clippy', '-j2', '--locked', '--all-targets', '--', '-D', 'warnings'],
	['cargo', 'test', '-j2', '--locked', '--test', 's00_contracts'],
	...['format:ts:check', 'check:types', 'check:openapi', 'check:generated', 'check:docs', 'check:dependencies'].map((script) => ['bun', 'run', script]),
	['bun', 'test', 'tools/lab', 'tools/contracts', 'checks/docs'],
];
const fallowFile = 'fallow-health.json';

async function protectedFiles(before: Awaited<ReturnType<typeof codeSnapshot>>) {
	const baseline = (await Bun.file(join(root, '.local/p14-baseline.json')).json()) as typeof before;
	const p13 = (await Bun.file(join(root, 'docs/reports/implementation/P13-EVIDENCE.json')).json()) as { verificationSource: string };
	const history = (await Bun.file(join(root, 'docs/decisions/2026-10-27-PRESERVED-FILES.json')).json()) as { files: { path: string; sha256: string }[] };

	const baselineHash = new Bun.CryptoHasher('sha256').update(JSON.stringify(baseline.files)).digest('hex');
	const fixed = Object.entries(baseline.files).filter(
		([path]) => /^migrations\/[0-9]{3}_.+\.sql$/.test(path) || /(^|\/)(Cargo\.(toml|lock)|bun\.lock|package\.json|rust-toolchain\.toml)$/.test(path),
	);
	const legacy = fixed.filter(([path]) => path.startsWith('migrations/'));
	const historical = await Promise.all(history.files.map(async (row) => ({ ...row, match: (await sha256(join(root, row.path))) === row.sha256 })));
	const fixedComparison = fixed.map(([path, hash]) => ({ path, sha256: hash, match: before.files[path] === hash }));
	const pass =
		baseline.digest === p13.verificationSource &&
		baselineHash === baseline.digest &&
		legacy.length === 110 &&
		legacy.every(([path], index) => Number(path.slice(11, 14)) === index + 1) &&
		fixedComparison.every((row) => row.match) &&
		historical.length === 19 &&
		historical.every((row) => row.match);

	return { baseline, pass, historical, fixedComparison };
}

async function fallowScope(directory: string, current: Record<string, string>, baseline: Record<string, string>) {
	const paths = Object.keys(current).filter((path) => /\.(ts|vue)$/.test(path) && !path.endsWith('.d.ts') && current[path] !== baseline[path]);
	const diffs: string[] = [];

	for (const path of paths) {
		const lines = (await Bun.file(join(root, path)).text()).trimEnd().split(/\r?\n/);

		diffs.push(
			`diff --git a/${path} b/${path}\n--- a/${path}\n+++ b/${path}\n@@ -0,0 +1,${lines.length} @@\n${lines.map((line) => '+' + line).join('\n')}\n`,
		);
	}

	const patch = join(directory, 'fallow-scope.diff');

	await Bun.write(patch, diffs.join(''));

	const argv = [
		'node',
		join(process.env.APPDATA ?? '', 'npm/node_modules/fallow/bin/fallow'),
		'health',
		'--root',
		root,
		'--no-cache',
		'--threads',
		'2',
		'--format',
		'json',
		'--quiet',
		'--complexity',
		'--diff-file',
		patch,
	];
	const { out, ...record } = await recordCommand(directory, 'fallow-command.txt', argv);

	await Bun.write(join(directory, fallowFile), out);

	const analysis = JSON.parse(out) as { kind?: string; findings?: unknown[] };

	return {
		...record,
		paths,
		findings : analysis.findings?.length,
		pass     : paths.length > 0 && [0, 1].includes(record.exit) && analysis.kind === 'health' && Array.isArray(analysis.findings),
	};
}

export async function generateStatic() {
	const id = crypto.randomUUID(),
		directory = join(reviewRoot, id),
		before = await codeSnapshot();

	await mkdir(directory, { recursive: true });

	const protection = await protectedFiles(before);
	const results = [];

	for (const [index, argv] of commands.entries()) {
		const { out: _, ...result } = await recordCommand(directory, `static-${index}.txt`, argv);

		results.push(result);
	}

	const dependencies = await p14Dependencies(directory);
	const fallow = await fallowScope(directory, before.files, protection.baseline.files);
	const stable = before.digest === (await codeSnapshot()).digest;
	const proof = {
		artifactId : id,
		checkedAt  : new Date().toISOString(),
		source     : before.digest,
		pass       : stable && protection.pass && results.every((row) => row.exit === 0) && dependencies.pass && fallow.pass,
		stable,
		results,
		fallow,
		dependencies,
		protected: { pass: protection.pass, migrations: 110, history: protection.historical, fixed: protection.fixedComparison },
	};

	await writeProof(join(directory, 'static.json'), proof);
	await writeProof(join(reviewRoot, 'static-current.json'), { id });

	return { ...proof, path: join(directory, 'static.json') };
}

export async function requireCurrentStatic(source: string) {
	const { id } = (await Bun.file(join(reviewRoot, 'static-current.json')).json()) as { id: string };

	if (!/^[a-f0-9-]{36}$/.test(id)) throw new Error('P14_static_path_invalid');

	const directory = join(reviewRoot, id);
	const path = join(directory, 'static.json');
	const proof = (await Bun.file(path).json()) as Omit<Awaited<ReturnType<typeof generateStatic>>, 'path'>;
	const recorded = commands.map((argv, i) => {
		const evidence = proof.results[i];

		return evidence?.file === `static-${i}.txt` && evidence.exit === 0 && JSON.stringify(evidence.argv) === JSON.stringify(argv);
	});

	if (
		proof.artifactId !== id ||
		!proof.pass ||
		!proof.stable ||
		proof.source !== source ||
		proof.results.length !== commands.length ||
		recorded.includes(false) ||
		!proof.fallow.pass ||
		proof.fallow.file !== 'fallow-command.txt' ||
		!proof.dependencies.pass ||
		!proof.protected.pass
	)
		throw new Error('P14_current_static_evidence_required');

	for (const record of [...proof.results, proof.fallow, ...proof.dependencies.localReview.records]) {
		const file = join(directory, record.file);

		if ((await sha256(file)) !== record.sha256 || !(await Bun.file(file).text()).endsWith(`\nexit=${record.exit}\n`))
			throw new Error('P14_static_artifact_hash_mismatch');
	}

	return { path, sha256: await sha256(path), fallowFindings: proof.fallow.findings };
}

if (import.meta.main) {
	try {
		const result = await generateStatic();

		console.log(JSON.stringify({ path: result.path, source: result.source, pass: result.pass, fallowFindings: result.fallow.findings }));
		process.exitCode = result.pass ? 0 : 1;
	} catch (error) {
		console.error('P14 static evidence failed:', error instanceof Error ? error.message : 'unknown');
		process.exitCode = 1;
	}
}
