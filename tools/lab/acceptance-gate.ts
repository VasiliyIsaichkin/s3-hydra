export type CaseResult = { id: string; pass: boolean; details?: unknown };

export function largeEvidence(value: unknown): boolean {
	if (!value || typeof value !== 'object') return false;
	type Oracle = { bytes?: number; sha256?: string };

	const v = value as {
		resources? : { complete?: boolean };
		bytes?     : number;
		upload?    : {
			parts?                   : number;
			partSize?                : number;
			clientConcurrency?       : number;
			generatorChunkBytes?     : number;
			beforeFaultNativeBParts? : number;
			faultAtPart?             : number;
			expectedSha?             : string;
			resources?               : { complete?: boolean };
		};
		verification?: { raw?: Oracle[]; failover?: Oracle; resources?: { complete?: boolean } };
	};
	const u = v.upload,
		r = v.verification,
		sha = u?.expectedSha;

	if (typeof sha !== 'string' || !/^[a-f0-9]{64}$/.test(sha) || !Array.isArray(r?.raw) || r.raw.length !== 2 || !r.failover) return false;
	return (
		v.resources?.complete === true &&
		v.bytes === 6442450944 &&
		u?.parts === 768 &&
		u.partSize === 8388608 &&
		u.clientConcurrency === 2 &&
		u.generatorChunkBytes === 65536 &&
		u.beforeFaultNativeBParts === 752 &&
		u.faultAtPart === 753 &&
		u.resources?.complete === true &&
		r.resources?.complete === true &&
		[...r.raw, r.failover].every((copy) => copy?.bytes === 6442450944 && copy.sha256 === sha)
	);
}

export function requiredResults(
	expected       : readonly string[],
	actual         : readonly { id: string; status: string }[],
	allowedIgnored : readonly string[] = [],
): CaseResult[] {
	const registry = [...expected, ...allowedIgnored];

	if (!expected.length || new Set(registry).size !== registry.length) return [{ id: 'invalid_registry', pass: false }];
	return [
		...registry.map((id) => {
			const matches = actual.filter((row) => row.id === id);

			return {
				id,
				pass    : matches.length === 1 && matches[0].status === (allowedIgnored.includes(id) ? 'IGNORED' : 'PASS'),
				details : matches.length === 1 ? matches[0].status : matches.length === 0 ? 'MISSING' : 'DUPLICATE',
			};
		}),
		...actual.filter((row) => !registry.includes(row.id)).map((row) => ({ id: `unregistered:${row.id}`, pass: false, details: row.status })),
	];
}

export function nativeResults(
	forms : readonly { algorithm: string; type: string }[],
	rows  : readonly { algorithm: string; type: string; source: string; state: string; cleanup: string }[],
): CaseResult[] {
	const sources = [...new Set(rows.map((row) => row.source))].sort();
	const id = (source: string, algorithm: string, type: string) => `${source}:${algorithm}/${type}`;
	const expected = sources.flatMap((source) => forms.map((form) => id(source, form.algorithm, form.type)));

	return [
		{ id: 'source_set', pass: sources.length === 2 && sources.every(Boolean) },
		...requiredResults(
			expected,
			rows.map((row) => ({
				id     : id(row.source, row.algorithm, row.type),
				status : ['supported', 'unsupported'].includes(row.state) && row.cleanup === 'clean' ? 'PASS' : 'FAIL',
			})),
		),
	];
}

export function phaseStatus(expected: string[], results: CaseResult[], cleanup: boolean, sourceStable: boolean) {
	if (!expected.length || !sourceStable || expected.some((id) => !results.some((r) => r.id === id && r.pass)) || results.some((r) => !r.pass)) return 'FAIL';
	return cleanup ? 'phase_gate_passed' : 'tests_passed';
}

export function testCases(output: string) {
	const cases: { id: string; status: 'PASS' | 'FAIL' | 'IGNORED' }[] = [];

	let current: string | undefined;

	for (const line of output.split(/\r?\n/)) {
		const start = /^test ([\w:]+) \.\.\. (.*)$/.exec(line);

		if (start) current = start[1];

		const value = start?.[2] ?? line;
		const status = /^ok\b/.test(value) ? 'PASS' : /^FAILED\b/.test(value) ? 'FAIL' : /^ignored\b/.test(value) ? 'IGNORED' : undefined;

		if (current && status) {
			cases.push({ id: current, status });
			current = undefined;
		}
	}

	return cases;
}
