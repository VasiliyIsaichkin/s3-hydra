import assert from 'node:assert/strict';
import { readFile, realpath } from 'node:fs/promises';
import { connect, type ClientHttp2Session } from 'node:http2';
import { Agent, request } from 'node:https';
import { join, relative } from 'node:path';

import { sha256, signHeaders } from '../../checks/s3s/sigv4';
import { root, type Manifest } from './model';

type Input = { manifest: string; bucket: string; key: string; access: string; secret: string; sha256: string };
type Reply = { status: number; body: Buffer; upstream?: string };

async function run(input: Input) {
	const path = await realpath(input.manifest);
	const local = await realpath(join(root, '.local/lab'));
	const scope = relative(local, path);

	assert(!scope.startsWith('..') && scope.endsWith('manifest.json'), 'p10_http_scope');

	const manifest: Manifest = JSON.parse(await readFile(path, 'utf8'));
	const ca = await readFile(join(manifest.directory, 'private/ca.crt'));
	const origin = `https://localhost:${manifest.ports.s3Lb}`;
	const url = new URL(`/${input.bucket}/${encodeURIComponent(input.key)}`, origin);
	const signed = () => signHeaders({ method: 'GET', url, accessKey: input.access, secretKey: input.secret });
	const check = (reply: Reply) => {
		assert.equal(reply.status, 200, 'p10_http_status');
		assert.equal(sha256(reply.body), input.sha256, 'p10_http_bytes');
	};
	const h1 = (agent: Agent | false): Promise<Reply> =>
		new Promise((resolve, reject) => {
			const value = signed();
			const call = request(
				{
					hostname   : '127.0.0.1',
					servername : 'localhost',
					port       : manifest.ports.s3Lb,
					method     : 'GET',
					path       : value.url.pathname + value.url.search,
					headers    : value.headers,
					ca,
					agent,
					timeout: 15000,
				},
				(response) => {
					const chunks: Buffer[] = [];

					let total = 0;

					response.on('data', (chunk: Buffer) => {
						total += chunk.length;

						if (total > 2097152) call.destroy(new Error('p10_http_body_limit'));
						else chunks.push(chunk);
					});

					response.on('error', reject);

					response.on('end', () =>
						resolve({
							status   : response.statusCode ?? 0,
							body     : Buffer.concat(chunks),
							upstream : response.headers['x-hydra-lab-upstream'] as string,
						}),
					);
				},
			);

			call.on('error', reject);
			call.on('timeout', () => call.destroy(new Error('p10_http_timeout')));
			call.end();
		});
	const h2 = (session: ClientHttp2Session): Promise<Reply> =>
		new Promise((resolve, reject) => {
			const value = signed();
			const { host, ...headers } = value.headers;
			const call = session.request({ ':method': 'GET', ':path': value.url.pathname + value.url.search, ':authority': host, ...headers });
			const chunks: Buffer[] = [];

			let status = 0,
				upstream: string | undefined,
				total = 0;

			call.setTimeout(15000, () => call.destroy(new Error('p10_http_timeout')));

			call.on('response', (headers) => {
				status = Number(headers[':status']);
				upstream = headers['x-hydra-lab-upstream'] as string;
			});

			call.on('data', (chunk: Buffer) => {
				total += chunk.length;

				if (total > 2097152) call.destroy(new Error('p10_http_body_limit'));
				else chunks.push(chunk);
			});

			call.on('error', reject);
			call.on('end', () => resolve({ status, body: Buffer.concat(chunks), upstream }));
			call.end();
		});
	const count = manifest.ports.hydra.length;
	const expected = manifest.ports.hydra.map((p) => `tcp/127.0.0.1:${p.s3}`).sort();
	const variants: { id: string; pass: boolean; requests: number; owners: string[] }[] = [];
	const record = (name: string, replies: Reply[]) => {
		replies.forEach(check);

		const owners = [...new Set(replies.map((r) => r.upstream!))].sort();

		assert.deepEqual(owners, expected, `p10_http_every_ready_owner:${name}:${JSON.stringify({ owners, expected })}`);
		variants.push({ id: `T10-LB-01:n${count}-${name}`, pass: true, requests: replies.length, owners });
	};

	for (const keepalive of [false, true]) {
		const agent = keepalive ? new Agent({ keepAlive: true, maxSockets: 1 }) : false;

		try {
			const replies: Reply[] = [];

			for (let i = 0; i < count * 4; i++) replies.push(await h1(agent));
			record(keepalive ? 'h1-keepalive' : 'h1-new', replies);
		} finally {
			if (agent) agent.destroy();
		}
	}

	const session = connect(origin, { ca, servername: 'localhost' });

	try {
		await new Promise<void>((resolve, reject) => {
			session.once('connect', resolve);
			session.once('error', reject);
		});

		assert.equal(session.alpnProtocol, 'h2', 'p10_http_actual_alpn');
		record('h2-edge', await Promise.all(Array.from({ length: count * 4 }, () => h2(session))));
	} finally {
		session.destroy();
	}

	for (const ports of manifest.ports.hydra) {
		const direct = connect(`http://127.0.0.1:${ports.s3}`);

		try {
			await new Promise<void>((resolve, reject) => {
				direct.once('connect', resolve);
				direct.once('error', reject);
			});

			check(await h2(direct));
			assert.equal(direct.remoteSettings.maxConcurrentStreams, 64, 'p10_actual_h2_stream_cap');
		} finally {
			direct.destroy();
		}
	}

	variants.push({ id: `T10-LB-01:n${count}-h2-direct`, pass: true, requests: count, owners: expected });

	return { pass: true, runtime: `Bun${Bun.version}`, variants };
}

if (import.meta.main) {
	try {
		const input = await Bun.stdin.text();

		assert(input.length <= 16384, 'p10_http_input_limit');
		console.log(JSON.stringify(await run(JSON.parse(input))));
	} catch (error) {
		console.error(JSON.stringify({ error: 'p10_http_control_failed', reason: error instanceof Error ? error.message.split('\n')[0] : 'unknown' }));
		process.exitCode = 1;
	}
}
