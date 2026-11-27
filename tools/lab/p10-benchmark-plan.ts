export type BenchmarkWindow = {
	family        : string;
	variant       : string;
	endpoint      : 'direct-a' | 'direct-b' | 'hydra1' | 'hydra2' | 'hydra4';
	size          : number;
	concurrency   : number;
	repeat        : number;
	mode          : 'healthy' | 'degraded' | 'active-repair' | 'expanded';
	warmupMs      : number;
	measurementMs : number;
};

export function isBenchmarkWindow(value: unknown): value is BenchmarkWindow {
	if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
	return benchmarkWindows().some(
		(window) =>
			Object.keys(value).length === Object.keys(window).length &&
			Object.entries(window).every(([key, expected]) => (value as Record<string, unknown>)[key] === expected),
	);
}

export function benchmarkWindows(): BenchmarkWindow[] {
	const windows: BenchmarkWindow[] = [];
	const add = (
		family      : string,
		variant     : string,
		endpoint    : BenchmarkWindow['endpoint'],
		size        : number,
		concurrency : number,
		mode        : BenchmarkWindow['mode'] = 'healthy',
	) => {
		for (let repeat = 1; repeat <= 3; repeat++)
			windows.push({ family, variant, endpoint, size, concurrency, mode, repeat, warmupMs: 10000, measurementMs: 60000 });
	};

	for (const endpoint of ['direct-a', 'direct-b', 'hydra1', 'hydra2', 'hydra4'] as const) {
		for (const [label, size] of [
			['64k', 65536],
			['256k', 262144],
			['1m', 1048576],
		] as const)
			add('T10-BENCH-01', `${endpoint}-${label}-c32`, endpoint, size, 32);

		add('T10-BENCH-01', `${endpoint}-64k-c128`, endpoint, 65536, 128);
	}

	for (const endpoint of ['direct-a', 'hydra2'] as const)
		for (const [label, size] of [
			['4k', 4096],
			['1m', 1048576],
		] as const)
			for (const concurrency of [1, 8]) add('T10-BENCH-02', `${endpoint}-${label}-c${concurrency}`, endpoint, size, concurrency);

	for (const mode of ['healthy', 'degraded', 'active-repair'] as const) add('T10-BENCH-04', mode, 'hydra2', 65536, 32, mode);
	for (const mode of ['healthy', 'expanded'] as const)
		for (const [label, size] of [
			['64k', 65536],
			['1m', 1048576],
		] as const)
			add('T10-BENCH-05', `${mode === 'healthy' ? 'fixed' : 'expanded'}-${label}`, 'hydra4', size, 128, mode);

	const paired = windows
		.filter((w) => ['T10-BENCH-04', 'T10-BENCH-05'].includes(w.family))
		.sort(
			(a, b) =>
				a.family.localeCompare(b.family) ||
				a.repeat - b.repeat ||
				a.size - b.size ||
				['healthy', 'degraded', 'active-repair', 'expanded'].indexOf(a.mode) - ['healthy', 'degraded', 'active-repair', 'expanded'].indexOf(b.mode),
		);

	return [...windows.filter((w) => !['T10-BENCH-04', 'T10-BENCH-05'].includes(w.family)), ...paired];
}

if (import.meta.main) console.log(JSON.stringify(benchmarkWindows()));
