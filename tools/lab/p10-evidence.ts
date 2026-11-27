import { requiredResults, type CaseResult } from './acceptance-gate';

export type RuntimeEvidence = { id: string; pass: boolean; test: string };

export function runtimeEvidence(raw: string): RuntimeEvidence[] {
	let test = '';

	const rows: RuntimeEvidence[] = [];

	for (const line of raw.split(/\r?\n/)) {
		const start = /^test ([\w:]+) \.\.\. /.exec(line);

		if (start) test = start[1];

		const at = line.indexOf('p10_evidence: ');

		if (at < 0) continue;

		let report: { pass?: boolean; variants?: { id?: unknown; pass?: unknown }[] };

		try {
			report = JSON.parse(line.slice(at + 14));
		} catch {
			throw new Error('p10_evidence_malformed');
		}

		if (!report.variants) continue;
		for (const value of report.variants) {
			if (typeof value.id !== 'string' || typeof value.pass !== 'boolean') throw new Error('p10_evidence_variant_invalid');
			rows.push({ id: value.id, pass: report.pass === true && value.pass, test });
		}
	}

	return rows;
}

export function checkBoundEvidence(ids: string[], test: string, raw: string, valid: boolean): CaseResult[] {
	const rows = runtimeEvidence(raw).filter((row) => ids.includes(row.id));

	return requiredResults(
		ids,
		rows.map((row) => ({ id: row.id, status: row.pass && row.test === test && valid ? 'PASS' : 'FAIL' })),
	);
}
