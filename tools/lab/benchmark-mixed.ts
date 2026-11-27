import type { BenchmarkWindow } from './p10-benchmark-plan';

export function mixedKey(window: BenchmarkWindow, durationMs: number, worker: number, cycle: number, suffix: 'a' | 'b' | 'delete') {
	if (suffix === 'delete' && cycle >= deleteCapacity(durationMs)) throw new Error('benchmark_delete_corpus_exhausted');
	return `s10-bench-mixed-${window.mode}-${window.repeat}-${durationMs}-${worker}-${cycle}-${suffix}`;
}

export function deleteCapacity(durationMs: number) {
	return durationMs === 10000 ? 8 : 32;
}

if (import.meta.main) {
	const window = JSON.parse(await Bun.stdin.text()) as BenchmarkWindow;
	const keys: string[] = [];

	for (const duration of [10000, 60000])
		for (let worker = 0; worker < 32; worker++)
			for (let cycle = 0; cycle < deleteCapacity(duration); cycle++) keys.push(mixedKey(window, duration, worker, cycle, 'delete'));

	console.log(JSON.stringify(keys));
}
