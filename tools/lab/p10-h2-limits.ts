import assert from 'node:assert/strict';
import { connect, constants } from 'node:http2';

import { signHeaders } from '../../checks/s3s/sigv4';
import { readManifest } from './system';

if (import.meta.main) {
	try {
		const raw = await Bun.stdin.text();

		assert(raw.length < 16384);

		const i = JSON.parse(raw) as { runId: string; bucket: string; key: string; access: string; secret: string };
		const m = await readManifest(i.runId),
			origin = `http://127.0.0.1:${m.ports.hydra[0].s3}`;

		assert(i.key === 's10-h2-limits');

		const session = connect(origin);
		const calls: ReturnType<typeof session.request>[] = [];

		try {
			const settings = await new Promise<{ maxConcurrentStreams?: number }>((resolve, reject) => {
				session.once('remoteSettings', resolve);
				session.once('error', reject);
				setTimeout(() => reject(new Error('h2_settings_deadline')), 3000).unref();
			});

			assert.equal(settings.maxConcurrentStreams, 64);

			const signed = signHeaders({ method: 'GET', url: origin + `/${i.bucket}/${i.key}`, accessKey: i.access, secretKey: i.secret });
			const { host, ...headers } = signed.headers;

			for (let n = 0; n < 128; n++) {
				const call = session.request({ ':method': 'GET', ':path': signed.url.pathname, ':authority': host, ...headers });

				call.on('error', () => {});
				call.on('response', () => call.pause());
				call.end();
				calls.push(call);
			}

			await new Promise<void>((resolve, reject) => session.ping((error) => (error ? reject(error) : resolve())));

			const active = calls.filter((c) => c.id !== undefined && !c.closed).length;

			assert(active > 0 && active <= 64, 'h2_active_stream_ceiling');

			for (const call of calls) call.close(constants.NGHTTP2_CANCEL);

			console.log(
				JSON.stringify({
					pass                 : true,
					advertisedMaxStreams : settings.maxConcurrentStreams,
					requested            : 128,
					observedActive       : active,
					scope                : 'actual h2c settings/flow ceiling; full byte correctness checked separately',
				}),
			);
		} finally {
			for (const call of calls) call.destroy();
			session.destroy();
		}
	} catch {
		console.log(JSON.stringify({ pass: false, reason: 'h2_resource_control_failed' }));
		process.exitCode = 1;
	}
}
