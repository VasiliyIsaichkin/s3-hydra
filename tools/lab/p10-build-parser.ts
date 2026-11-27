import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';

import { root } from './model';
import { buildOnlyParser, type CargoGraph } from './p10-cargo-review';

type ParserFile = { name: string; sha256: string };

const reviewedRoots = [
	['ff9ebf13e5d5d90bd46349b3b2d9c8b32f7e12cd5832e858f06e01a9a07e364d', 'bb6a13584edc600883f363dc18050d3d5037adaa58fea2842d9bbde0a121c1b1'],
	// P11: bounded tonic codec; identical355 locked package identities; skip_source_info retained.
	['d980a6595915ff795e7cfa334a1653e72145c6e725838c54af7be0acff065f97', '9f155cdae5e01b9b4ef0f30f824ce300d59f5d0f6630149c4788e8f4310355a5'],
];
const expected: Record<string, string> = {
	'prost-build/ast.rs'            : 'deb9c2a75780d79c10a772c0d62c2e8c95d931b1aebb8a77a081c82068c9d7f9',
	'prost-build/config.rs'         : 'bcc4a956aded56bb843c7caec63aaf77e9b1c5b4737b7ea2fd3ab57e2343a8e8',
	'prost-build/code_generator.rs' : '68d0a9d81eec5e38f6b3b731e5c814a47a6fbb140314203b485c3952944879f8',
	'tonic-prost-build/lib.rs'      : '9a4eace3aeed20fd089589938e2e4dca1947f0d011939b66ccdcd8e40d81181f',
};

export function parserFilesVerified(files: ParserFile[]) {
	return (
		files.length === Object.keys(expected).length + 2 &&
		new Set(files.map((f) => f.name)).size === files.length &&
		reviewedRoots.some(
			([build, lock]) => files.find((f) => f.name === 'build.rs')?.sha256 === build && files.find((f) => f.name === 'Cargo.lock')?.sha256 === lock,
		) &&
		files.every((f) => ['build.rs', 'Cargo.lock'].includes(f.name) || expected[f.name] === f.sha256)
	);
}

export async function buildParserEvidence() {
	try {
		const metadata = JSON.parse(await readFile(join(root, '.local/p00/cargo-metadata.json'), 'utf8')) as CargoGraph;
		const packageRoot = metadata.packages.find((p) => p.id === metadata.resolve.root);

		if (!packageRoot || packageRoot.name !== 's3-hydra' || resolve(packageRoot.manifest_path) !== join(root, 'Cargo.toml')) throw Error('root');

		const packageDirectory = (name: string, version: string) => {
			const packages = metadata.packages.filter((p) => p.name === name);

			if (packages.length !== 1 || packages[0].version !== version || !packages[0].source?.startsWith('registry+')) throw Error('package');
			return dirname(packages[0].manifest_path);
		};
		const prost = packageDirectory('prost-build', '0.14.4');
		const tonic = packageDirectory('tonic-prost-build', '0.14.8');
		const paths: [string, string][] = [
			['build.rs', join(root, 'build.rs')],
			['Cargo.lock', join(root, 'Cargo.lock')],
			...['ast', 'config', 'code_generator'].map((name) => [`prost-build/${name}.rs`, join(prost, `src/${name}.rs`)] as [string, string]),
			['tonic-prost-build/lib.rs', join(tonic, 'src/lib.rs')],
		];
		const files = await Promise.all(
			paths.map(async ([name, path]) => ({
				name,
				sha256: createHash('sha256')
					.update(await readFile(path))
					.digest('hex'),
			})),
		);
		const buildOnly = buildOnlyParser(metadata);

		return {
			verified: buildOnly && parserFilesVerified(files),
			buildOnly,
			files,
			scope    : 'Pinned build.rs suppresses SourceCodeInfo; no Markdown comments reach this build-only parser. Upstream package remains affected.',
			document : 'docs/reports/implementation/2026-11-02-P10-BUILD-ADVISORY.md',
		};
	} catch {
		return {
			verified  : false,
			buildOnly : false,
			files     : [],
			scope     : 'Build parser evidence unavailable or changed; review required.',
			document  : 'docs/reports/implementation/2026-11-02-P10-BUILD-ADVISORY.md',
		};
	}
}
