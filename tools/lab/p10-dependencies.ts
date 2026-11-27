import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { root } from './model';
import { buildParserEvidence } from './p10-build-parser';
import { reviewedCargo, type CargoBatch, type CargoGraph, type CargoReview } from './p10-cargo-review';

type NpmAudit = { cwd: string; exitCode: number; stdout: string; stderr: string };

export function reviewedNpm(audits: NpmAudit[]) {
	if (
		audits.length !== 3 ||
		new Set(audits.map((a) => a.cwd)).size !== 3 ||
		!['.', 'tools/contracts', 'tools/formatter'].every((c) => audits.some((a) => a.cwd === c))
	)
		return false;

	return audits.every((a) => {
		let value: Record<string, { url: string; severity: string }[]>;

		try {
			value = JSON.parse(a.stdout);
		} catch {
			return false;
		}

		if (a.exitCode === 0) return Object.keys(value).length === 0;
		return (
			a.cwd === 'tools/contracts' &&
			a.exitCode === 1 &&
			Object.keys(value).length === 1 &&
			value.minimatch?.length === 1 &&
			value.minimatch[0].url === 'https://github.com/advisories/GHSA-g3hv-75wg-m249' &&
			value.minimatch[0].severity === 'moderate'
		);
	});
}

export async function dependencyPolicy(reviews: readonly CargoReview[] = []) {
	const r = JSON.parse(await readFile(join(root, '.local/p00/dependencies.json'), 'utf8')) as {
		cargoPackages         : number;
		missingLicenseText    : string[];
		missingNpmLicenseText : string[];
		osv                   : CargoBatch[];
		npm                   : NpmAudit[];
	};
	const paths = ['tools/contracts/node_modules/minimatch/minimatch.js', 'tools/contracts/node_modules/@redocly/openapi-core/lib/utils.js'];
	const sources = await Promise.all(paths.map((p) => readFile(join(root, p), 'utf8')));
	const hashes = sources.map((s) => createHash('sha256').update(s).digest('hex'));
	const p = JSON.parse(await readFile(join(root, 'tools/contracts/node_modules/minimatch/package.json'), 'utf8'));
	const exposure =
		p.version === '5.1.9' &&
		hashes[0] === '1339bca8b70e33847860daa8fc3ccfa62487e143670da01a3b718d40d5fd424f' &&
		hashes[1] === '896a9acce92e3e5905aa267e895985d57888a87f500d58c29da9c8f9d488ff1c' &&
		['optimizationLevel', 'firstPhasePreProcess', 'secondPhasePreProcess'].every((n) => !sources[0].includes(n)) &&
		sources[1].includes('return minimatch(url, pattern);');
	const metadata = JSON.parse(await readFile(join(root, '.local/p00/cargo-metadata.json'), 'utf8')) as CargoGraph;
	const expected = metadata.packages.filter((p) => p.source?.startsWith('registry+')).map((p) => `${p.name}@${p.version}`);
	const countMatches = r.cargoPackages === metadata.packages.filter((p) => p.source !== null).length;
	const cargo = countMatches && reviewedCargo(r.osv, false, expected);
	const buildReview = await buildParserEvidence();
	const cargoReviewed = countMatches && reviewedCargo(r.osv, buildReview.verified, expected, reviews);

	return {
		pass                    : cargoReviewed && r.missingLicenseText.length === 0 && r.missingNpmLicenseText.length === 0 && reviewedNpm(r.npm) && exposure,
		npmAuditClean           : r.npm.every((a) => a.exitCode === 0),
		restrictedDevToolReview : {
			advisory                      : 'GHSA-g3hv-75wg-m249',
			version                       : p.version,
			exposurePreconditionsVerified : exposure,
			files                         : paths.map((path, i) => ({ path, sha256: hashes[i] })),
			scope                         : 'local trusted OpenAPI type generation; no Node runtime in Hydra; vulnerable optimizationLevel>=2 algorithm absent from pinned5.1.9',
			document                      : 'docs/reports/implementation/2026-11-01-P10-DEPENDENCIES.md',
		},
		cargoAdvisoriesClean          : cargo,
		cargoAdvisoriesReviewed       : cargoReviewed,
		cargoExpectedRegistryPackages : expected.length,
		restrictedBuildToolReview     : { advisory: 'RUSTSEC-2026-0433', version: '0.13.5', ...buildReview },
	};
}
