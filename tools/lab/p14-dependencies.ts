import { dirname, join } from 'node:path';

import { root } from './model';
import { dependencyPolicy } from './p10-dependencies';
import { recordCommand } from './p14-proof';
import type { CargoGraph, CargoReview } from './p10-cargo-review';

const reviews: CargoReview[] = [
	{ package: 'pin-utils@0.1.0', id: 'RUSTSEC-2026-0441', modified: '2026-11-05T09:00:02.627533Z' },
	{ package: 'rustix@1.1.4', id: 'RUSTSEC-2026-0486', modified: '2026-11-11T08:45:02.466292Z' },
	{ package: 'url@2.5.8', id: 'RUSTSEC-2026-0592', modified: '2026-11-22T10:00:02.260974Z' },
];

export async function p14Dependencies(directory: string) {
	const metadata = (await Bun.file(join(root, '.local/p00/cargo-metadata.json')).json()) as CargoGraph;
	const url = metadata.packages.find((pkg) => pkg.name === 'url' && pkg.version === '2.5.8');
	const callers = metadata.resolve.nodes.filter((node) => node.deps.some((edge) => edge.pkg === url?.id)).map((node) => node.id);
	const crates = metadata.packages.filter((pkg) => callers.includes(pkg.id));
	const names = crates.map((pkg) => pkg.name).sort();
	const graphMatches = names.join(',') === 'aws-sdk-s3,s3-hydra,s3s';
	const sources = crates.filter((pkg) => pkg.name !== 's3-hydra').map((pkg) => join(dirname(pkg.manifest_path), 'src'));

	const [rustix, origin] = await Promise.all([
		recordCommand(directory, 'dependencies-rustix-windows.txt', [
			'cargo',
			'tree',
			'--locked',
			'--target',
			'x86_64-pc-windows-msvc',
			'--invert',
			'rustix@1.1.4',
		]),
		recordCommand(directory, 'dependencies-url-callers.txt', [
			'rg',
			'--no-config',
			'-n',
			'-g',
			'*.rs',
			String.raw`(?:\.origin|Url::origin|quirks::origin)\s*\(`,
			'src',
			'build.rs',
			...sources,
		]),
	]);

	const rustixWindowsAbsent = rustix.exit === 0 && !rustix.out.trim();
	const recursiveOriginAbsent = graphMatches && origin.exit === 1 && !origin.out.trim();
	const verified = rustixWindowsAbsent && recursiveOriginAbsent;
	const policy = await dependencyPolicy(verified ? reviews : []);
	const { out: _rustix, ...rustixProof } = rustix;
	const { out: _origin, ...originProof } = origin;

	return {
		...policy,
		pass        : verified && policy.pass,
		localReview : {
			verified,
			rustixWindowsAbsent,
			recursiveOriginAbsent,
			callers: names,
			reviews,
			records  : [rustixProof, originProof],
			document : 'docs/reports/implementation/P14-DEPENDENCIES.md',
		},
	};
}
