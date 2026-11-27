import { expect, test } from 'bun:test';

import { deleteCapacity, mixedKey } from './benchmark-mixed';
import { benchmarkWindows } from './p10-benchmark-plan';

test('mixed benchmark separates PUT, settled DELETE corpus, warmup, modes, repeats and workers', () => {
	const keys = new Set<string>();

	let count = 0;

	for (const window of benchmarkWindows().filter((w) => w.family === 'T10-BENCH-04'))
		for (const duration of [10000, 60000])
			for (let worker = 0; worker < 32; worker++)
				for (let cycle = 0; cycle < deleteCapacity(duration); cycle++)
					for (const suffix of ['a', 'b', 'delete'] as const) {
						keys.add(mixedKey(window, duration, worker, cycle, suffix));
						count++;
					}

	expect(keys.size).toBe(count);
});

test('delete corpus is finite; a consumed slot cannot silently become a no-op DELETE', () => {
	const window = benchmarkWindows().find((w) => w.family === 'T10-BENCH-04')!;

	expect(() => mixedKey(window, 60000, 0, deleteCapacity(60000), 'delete')).toThrow('benchmark_delete_corpus_exhausted');
});
