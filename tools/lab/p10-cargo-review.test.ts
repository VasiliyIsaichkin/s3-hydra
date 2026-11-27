import { expect, test } from 'bun:test';

import { buildParserEvidence, parserFilesVerified } from './p10-build-parser';
import { buildOnlyParser, reviewedCargo, type CargoGraph } from './p10-cargo-review';

const known = (): Parameters<typeof reviewedCargo>[0] => [
	{ packages: ['pulldown-cmark@0.13.5'], response: { results: [{ vulns: [{ id: 'RUSTSEC-2026-0433', modified: '2026-11-02T11:30:18.315201Z' }] }] } },
];

test('full expected inventory rejects a missing whole batch, duplicate replacement and extra packages', () => {
	const clean = [
		{ packages: ['safe@1'], response: { results: [{}] } },
		{ packages: ['other@1'], response: { results: [{}] } },
	];
	const expected = ['safe@1', 'other@1'];

	expect(reviewedCargo(clean, false, expected)).toBe(true);
	expect(reviewedCargo(clean.slice(0, 1), false, expected)).toBe(false);
	expect(reviewedCargo([clean[0], clean[0]], false, expected)).toBe(false);
	expect(reviewedCargo(clean, false, ['safe@1'])).toBe(false);
	expect(reviewedCargo(clean, false, ['safe@1', 'safe@1'])).toBe(false);
});

test('reviewed Cargo retains a known warning only with verified nonexposure; incomplete or unknown audits fail closed', () => {
	expect(reviewedCargo(known(), true, ['pulldown-cmark@0.13.5'])).toBe(true);
	expect(reviewedCargo(known(), false, ['pulldown-cmark@0.13.5'])).toBe(false);
	expect(reviewedCargo([{ packages: ['safe@1.0.0'], response: { results: [{}] } }], false, ['safe@1.0.0'])).toBe(true);

	for (const bad of [
		[],
		[{ packages: ['safe@1.0.0'], response: { results: [] } }],
		[{ packages: ['safe@1.0.0'], limitation: 'timeout' }],
		known().map((b) => ({ ...b, packages: ['other@0.13.5'] })),
		known().map((b) => ({ ...b, packages: ['pulldown-cmark@0.13.6'] })),
		known().map((b) => ({ ...b, response: { results: [{ vulns: [{ id: 'RUSTSEC-unknown', modified: '2026-11-02T11:30:18.315201Z' }] }] } })),
		known().map((b) => ({ ...b, response: { results: [{ vulns: [{ id: 'RUSTSEC-2026-0433', modified: 'new' }] }] } })),
		known().map((b) => ({
			...b,
			response: { results: [{ vulns: [{ id: 'RUSTSEC-2026-0433', modified: '2026-11-02T11:30:18.315201Z' }, { id: 'RUSTSEC-new' }] }] },
		})),
	])
		expect(reviewedCargo(bad, true, ['pulldown-cmark@0.13.5'])).toBe(false);
});

test('a scoped advisory review rejects different packages and advisory revisions', () => {
	const advisory = { id: 'ADVISORY-TEST', modified: 'dev-fixture' };
	const batches = [{ packages: ['reviewed@1'], response: { results: [{ vulns: [advisory] }] } }];
	const expected = ['reviewed@1'];
	const review = { package: 'reviewed@1', ...advisory };

	expect(reviewedCargo(batches, false, expected)).toBe(false);
	expect(reviewedCargo(batches, false, expected, [review])).toBe(true);
	expect(reviewedCargo(batches, false, expected, [{ ...review, modified: 'changed' }])).toBe(false);
	expect(reviewedCargo(batches, false, expected, [{ ...review, package: 'another@1' }])).toBe(false);
});

function graph(): CargoGraph {
	return {
		packages: [
			{ id: 'root', name: 's3-hydra', version: '0.1.0', source: null, manifest_path: 'Cargo.toml' },
			{ id: 'codegen', name: 'codegen', version: '1', source: 'registry+example', manifest_path: 'codegen/Cargo.toml' },
			{ id: 'parser', name: 'pulldown-cmark', version: '0.13.5', source: 'registry+example', manifest_path: 'parser/Cargo.toml' },
		],
		resolve: {
			root  : 'root',
			nodes : [
				{ id: 'root', deps: [{ pkg: 'codegen', dep_kinds: [{ kind: 'build' }] }] },
				{ id: 'codegen', deps: [{ pkg: 'parser', dep_kinds: [{ kind: null }] }] },
				{ id: 'parser', deps: [] },
			],
		},
	};
}

test('build-only evidence rejects runtime reachability, disconnected packages and incomplete graph', () => {
	expect(buildOnlyParser(graph())).toBe(true);

	const runtime = graph();

	runtime.resolve.nodes[0].deps.push({ pkg: 'parser', dep_kinds: [{ kind: null }] });
	expect(buildOnlyParser(runtime)).toBe(false);

	const normal = graph();
	normal.resolve.nodes[0].deps[0].dep_kinds = [{ kind: null }];

	expect(buildOnlyParser(normal)).toBe(false);

	const disconnected = graph();
	disconnected.resolve.nodes[1].deps = [];

	expect(buildOnlyParser(disconnected)).toBe(false);

	const missing = graph();

	missing.resolve.nodes.pop();
	expect(buildOnlyParser(missing)).toBe(false);

	const wrongVersion = graph();
	wrongVersion.packages[2].version = '0.13.4';

	expect(buildOnlyParser(wrongVersion)).toBe(false);

	const wrongSource = graph();
	wrongSource.packages[2].source = 'git+other';

	expect(buildOnlyParser(wrongSource)).toBe(false);

	const missingKind = graph();
	missingKind.resolve.nodes[0].deps[0].dep_kinds = [];

	expect(buildOnlyParser(missingKind)).toBe(false);
});

test('malformed OSV result shapes cannot be treated as clean', () => {
	for (const value of [
		'[{"packages":["safe@1"],"response":{"results":[null]}}]',
		'[{"packages":["safe@1"],"response":{"results":[[]]}}]',
		'[{"packages":["safe@1"],"response":{"results":[{"vulns":{}}]}}]',
		'[{"packages":["safe@1"],"response":{"results":[{"vulns":"bad"}]}}]',
	])
		expect(reviewedCargo(JSON.parse(value), true, ['safe@1'])).toBe(false);
});

test('pinned suppression evidence is exact; changed, missing or duplicated source proofs fail closed', async () => {
	const proof = await buildParserEvidence();

	expect(proof.verified).toBe(true);
	expect(parserFilesVerified(proof.files)).toBe(true);
	expect(parserFilesVerified(proof.files.slice(1))).toBe(false);
	expect(parserFilesVerified([...proof.files.slice(1), proof.files[1]])).toBe(false);

	for (const file of proof.files) expect(parserFilesVerified(proof.files.map((f) => (f === file ? { ...f, sha256: 'changed' } : f)))).toBe(false);
});
