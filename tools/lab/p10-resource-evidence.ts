type ProcessSample = { Id: number; WorkingSet64: number; PeakWorkingSet64: number };
type Resources = {
	complete?       : boolean;
	errors?         : unknown[];
	processRecords? : { pid: number }[];
	samples?        : { processes: ProcessSample | ProcessSample[]; credits: { s3_hydra_body_credit_limit_bytes: number }[] }[];
};

/** Local regression bound, not an OS quota or production memory SLO. */
export function resourceEvidence(value: unknown) {
	const invalid = { pass: false, reason: 'resource_measurements_incomplete' };

	if (!value || typeof value !== 'object') return invalid;

	const r = value as Resources;

	if (!r.complete || !r.samples || r.samples.length < 2 || !r.processRecords?.length || r.errors?.length) return invalid;

	const ids = r.processRecords.map((p) => p.pid).toSorted();
	const points: { rss: number; peak: number; allowance: number }[] = [];

	for (const sample of r.samples) {
		const processes = Array.isArray(sample.processes) ? sample.processes : [sample.processes];

		if (
			processes.length !== ids.length ||
			processes
				.map((p) => p?.Id)
				.toSorted()
				.join() !== ids.join() ||
			sample.credits?.length !== ids.length
		)
			return invalid;

		if (processes.some((p) => ![p.WorkingSet64, p.PeakWorkingSet64].every((n) => Number.isSafeInteger(n) && n > 0))) return invalid;

		const limits = sample.credits.map((c) => c.s3_hydra_body_credit_limit_bytes);

		if (limits.some((n) => !Number.isSafeInteger(n) || n < 1)) return invalid;

		points.push({
			rss       : processes.reduce((n, p) => n + p.WorkingSet64, 0),
			peak      : processes.reduce((n, p) => n + p.PeakWorkingSet64, 0),
			allowance : 2 * limits.reduce((n, c) => n + c, 0),
		});
	}

	const first = points[0];
	const peakRssBytes = Math.max(...points.map((p) => p.rss));
	const growthBytes = Math.max(0, peakRssBytes - first.rss, Math.max(...points.map((p) => p.peak)) - first.peak);
	const growthAllowanceBytes = Math.min(...points.map((p) => p.allowance));

	return {
		pass            : growthBytes <= growthAllowanceBytes,
		initialRssBytes : first.rss,
		peakRssBytes,
		growthBytes,
		growthAllowanceBytes,
		sampling: '5s plus start/end; OS process peak retained; not a complete allocation trace',
	};
}

export function recoveryEvidence(value: unknown, bytes: number): boolean {
	if (!Array.isArray(value)) return false;

	const expected = ['hydra2', 'hydra2-degraded'].flatMap((endpoint) => [1, 2, 3].map((repeat) => `${endpoint}:${repeat}`));
	const rows = value.filter((r) => r?.bytes === bytes);

	return (
		rows.length === 6 &&
		rows.every((r) => Number.isSafeInteger(r.waitMs) && r.waitMs >= 0 && r.after === (r.endpoint === 'hydra2-degraded' ? 'restore_b' : 'get_response')) &&
		rows
			.map((r) => `${r.endpoint}:${r.repeat}`)
			.toSorted()
			.join() === expected.toSorted().join()
	);
}
