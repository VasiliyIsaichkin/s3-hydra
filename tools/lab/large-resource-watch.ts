import { createInterface } from 'node:readline';

import { registerLargeChild, sampleResources } from './large-resources';
import { assertResources } from './resources';
import { readManifest } from './system';

// The parent keeps stdin open across upload, repair, verification and cleanup.
// EOF ends the same PID/start-time-bound series, including the repair interval.
if (import.meta.main) {
	const lines = createInterface({ input: process.stdin, crlfDelay: Infinity })[Symbol.asyncIterator]();

	let finish: Awaited<ReturnType<typeof sampleResources>> | undefined;

	try {
		const first = await lines.next();

		if (first.done || !/^[0-9a-f-]{36}$/.test(first.value)) throw new Error('watch_scope');

		const manifest = await readManifest(first.value);

		await assertResources(manifest);
		await registerLargeChild(manifest.runId, 'resources');
		finish = await sampleResources(manifest);

		console.log(JSON.stringify({ ready: true }));

		if (!(await lines.next()).done) throw new Error('watch_unexpected_input');
		console.log(JSON.stringify(await finish()));
	} catch {
		console.log(JSON.stringify({ complete: false, error: 'large_resource_watch_failed' }));
		process.exitCode = 1;
	} finally {
		await finish?.().catch(() => undefined);
	}
}
