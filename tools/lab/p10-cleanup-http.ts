import assert from 'node:assert/strict';
import { join } from 'node:path';

import { registerLargeChild } from './large-resources';
import { multipartProtocol } from './multipart-protocol';
import { readManifest } from './system';

if (import.meta.main) {
	try {
		const raw = await Bun.stdin.text();

		assert(raw.length < 16384);

		const input = JSON.parse(raw) as { runId: string; bucket: string; key: string; access: string; secret: string };
		const m = await readManifest(input.runId);

		assert(m.profile === 'site' && m.sourceFixture === 'minio');
		await registerLargeChild(m.runId, 'resources');

		const result = await multipartProtocol({
			endpoint : `https://localhost:${m.ports.s3Lb}/`,
			bucket   : input.bucket,
			key      : input.key,
			access   : input.access,
			secret   : input.secret,
			caPath   : join(m.directory, 'private/ca.crt'),
		});

		console.log(JSON.stringify(result));
		process.exitCode = result.pass ? 0 : 1;
	} catch {
		console.log(JSON.stringify({ pass: false, error: 'p10_cleanup_protocol_failed' }));
		process.exitCode = 1;
	}
}
