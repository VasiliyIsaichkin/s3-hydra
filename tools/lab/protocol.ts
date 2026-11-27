import { readFile } from 'node:fs/promises';
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';

import { signHeaders, presign, sha256, type SignedRequest } from '../../checks/s3s/sigv4';
import { encodeChunks } from '../../checks/s3s/streaming';

// Test-only independent signing. Credentials arrive through stdin, never argv/files.
type Input = {
	endpoint     : string;
	bucket       : string;
	key          : string;
	access       : string;
	secret       : string;
	caPath?      : string;
	control      : string;
	controlToken : string;
	nativeBucket : string;
};

type Reply = { status: number; body: Buffer; headers: Record<string, string | string[] | undefined> };

async function run(input: Input) {
	const endpoint = new URL(input.endpoint);

	if (
		!['127.0.0.1', 'localhost'].includes(endpoint.hostname) ||
		!['http:', 'https:'].includes(endpoint.protocol) ||
		endpoint.pathname !== '/' ||
		!/^s05-[0-9a-f-]+$/.test(input.key)
	)
		throw new Error('local_protocol_scope_invalid');

	const ca = input.caPath ? await readFile(input.caPath) : undefined;

	if (endpoint.protocol === 'https:' && !ca) throw new Error('local_protocol_ca_required');

	const keys = new Set<string>();
	const results: { name: string; expected: number; actual: number; pass: boolean }[] = [];
	const bytes = Buffer.alloc(65536 + 1024, 0x61);
	const signed = (
		method : string,
		key    : string,
		extra  : { headers?: Record<string, string>; time?: Date; payloadHash?: string; presigned?: boolean; virtual?: boolean; data?: Buffer } = {},
	) => {
		keys.add(key);

		const url = new URL(endpoint);
		url.pathname = `/${input.bucket}/${key}`;

		if (extra.virtual) {
			url.hostname = `${input.bucket}.localhost`;
			url.pathname = `/${key}`;
		}

		const data = {
			method,
			url,
			accessKey   : input.access,
			secretKey   : input.secret,
			body        : extra.data ?? bytes,
			headers     : extra.headers,
			time        : extra.time,
			payloadHash : extra.payloadHash,
		};

		return extra.presigned ? presign(data, 60) : signHeaders(data);
	};
	const send = (method: string, signed: SignedRequest, body?: Buffer, unknownLength = false): Promise<Reply> =>
		new Promise((resolve, reject) => {
			const headers = {
				...signed.headers,
				...(unknownLength ? { 'transfer-encoding': 'chunked' } : body ? { 'content-length': String(body.length) } : {}),
			};
			const request = (endpoint.protocol === 'https:' ? httpsRequest : httpRequest)(
				{
					hostname : '127.0.0.1',
					port     : endpoint.port,
					method,
					path: signed.url.pathname + signed.url.search,
					headers,
					agent: false,
					ca,
					servername : 'localhost',
					timeout    : 15000,
				},
				(response) => {
					const chunks: Buffer[] = [];

					let count = 0;

					response.on('data', (data: Buffer) => {
						count += data.length;

						if (count > 8 * 1024 * 1024) {
							request.destroy();
							reject(new Error('protocol_response_limit'));
						} else chunks.push(data);
					});

					response.on('end', () => resolve({ status: response.statusCode ?? 0, headers: response.headers, body: Buffer.concat(chunks) }));
					response.on('error', () => reject(new Error('protocol_response_failed')));
				},
			);

			request.on('timeout', () => request.destroy(new Error('protocol_timeout')));
			request.on('error', () => reject(new Error('protocol_transport_failed')));
			request.end(body);
		});
	const record = (name: string, reply: Reply, expected: number, valid = true) =>
		results.push({ name, expected, actual: reply.status, pass: reply.status === expected && valid });
	const key = input.key;

	record('empty-put', await send('PUT', signed('PUT', `${key}-empty`, { data: Buffer.alloc(0) }), Buffer.alloc(0)), 200);
	{
		const empty = await send('GET', signed('GET', `${key}-empty`, { payloadHash: sha256('') }));

		record('empty-get', empty, 200, empty.body.length === 0);
	}

	record('unknown-length-put-unsupported', await send('PUT', signed('PUT', `${key}-unknown-length`, { payloadHash: 'UNSIGNED-PAYLOAD' }), bytes, true), 411);

	const streamed = await send('GET', signed('GET', `${key}-unknown-length`, { payloadHash: sha256('') }));

	record('unknown-length-not-published', streamed, 404);
	record('header-put', await send('PUT', signed('PUT', key), bytes), 200);

	const get = signed('GET', key, { payloadHash: sha256('') });

	let reply = await send('GET', get);

	record('header-get', reply, 200, reply.body.equals(bytes));

	for (const variant of ['key', 'query', 'header', 'body', 'unknown', 'future', 'expired'] as const) {
		const request = signed('PUT', `${key}-${variant}`, {
			headers: { 'x-amz-meta-probe': 'original' },
			...(variant === 'future' ? { time: new Date(Date.now() + 7200000) } : variant === 'expired' ? { time: new Date(Date.now() - 7200000) } : {}),
		});

		if (variant === 'key') request.url.pathname += '-tampered';
		if (variant === 'query') request.url.searchParams.set('tampered', 'yes');
		if (variant === 'header') request.headers['x-amz-meta-probe'] = 'changed';
		if (variant === 'unknown') request.headers.authorization = request.headers.authorization!.replace(input.access, 'unknown-synthetic-access');

		const body = variant === 'body' ? Buffer.alloc(bytes.length, 0x62) : bytes;

		record(`tamper-${variant}`, await send('PUT', request, body), variant === 'body' ? 400 : 403);
	}

	const pre = signed('PUT', `${key}-presigned`, { presigned: true, payloadHash: sha256(bytes) });

	record('presigned-put-sha256', await send('PUT', pre, bytes), 200);
	reply = await send('GET', signed('GET', `${key}-presigned`, { presigned: true, payloadHash: sha256('') }));

	record('presigned-get', reply, 200, reply.body.equals(bytes));

	const changed = signed('GET', key, { presigned: true, payloadHash: sha256('') });

	changed.url.searchParams.set('X-Amz-Expires', '61');
	record('presigned-tamper', await send('GET', changed), 403);
	record('presigned-expired', await send('GET', signed('GET', key, { presigned: true, payloadHash: sha256(''), time: new Date(Date.now() - 7200000) })), 403);
	record('virtual-host', await send('GET', signed('GET', key, { virtual: true, payloadHash: sha256('') })), 200);

	for (const variant of ['valid', 'valid-gzip', 'corrupt-chunk', 'trailer', 'corrupt-trailer', 'presigned'] as const) {
		const trailer = variant.includes('trailer');
		const target = `${key}-stream-${variant}`;
		const request = signed('PUT', target, {
			presigned   : variant === 'presigned',
			payloadHash : `STREAMING-AWS4-HMAC-SHA256-PAYLOAD${trailer ? '-TRAILER' : ''}`,
			headers     : {
				'content-encoding'             : variant === 'valid-gzip' ? 'aws-chunked, gzip' : 'aws-chunked',
				'x-amz-decoded-content-length' : String(bytes.length),
				...(trailer ? { 'x-amz-trailer': 'x-amz-checksum-sha256' } : {}),
			},
		});
		const body = encodeChunks(
			bytes,
			request,
			65536,
			trailer ? { 'x-amz-checksum-sha256': Buffer.from(sha256(bytes), 'hex').toString('base64') } : undefined,
		);

		if (variant === 'corrupt-chunk') {
			const at = body.indexOf('\r\n') + 2;
			body[at] = body[at]! ^ 1;
		}

		if (variant === 'corrupt-trailer') {
			const at = body.indexOf('x-amz-checksum-sha256:') + 'x-amz-checksum-sha256:'.length;
			body[at] = body[at] === 65 ? 66 : 65;
		}

		reply = await send('PUT', request, body);

		record(`stream-${variant}`, reply, variant === 'presigned' ? 501 : variant.startsWith('corrupt') ? 400 : 200);

		if (variant === 'valid' || variant === 'valid-gzip' || variant === 'trailer') {
			reply = await send('GET', signed('GET', target, { payloadHash: sha256('') }));

			record(
				`stream-${variant}-bytes`,
				reply,
				200,
				reply.body.equals(bytes) && (variant === 'valid-gzip' ? reply.headers['content-encoding'] === 'gzip' : !reply.headers['content-encoding']),
			);
		}
	}

	const large = Buffer.alloc(6 * 1024 * 1024, 0x63);
	const invalidEnd = signed('PUT', key, {
		data        : large,
		payloadHash : 'STREAMING-AWS4-HMAC-SHA256-PAYLOAD',
		headers     : { 'content-encoding': 'aws-chunked', 'x-amz-decoded-content-length': String(large.length) },
	});
	const framed = encodeChunks(large, invalidEnd);
	const last = framed.lastIndexOf('0;chunk-signature=') + '0;chunk-signature='.length;
	framed[last] = framed[last] === 97 ? 98 : 97;

	record('large-invalid-final-chunk', await send('PUT', invalidEnd, framed), 400);

	const previous = await send('GET', signed('GET', key, { payloadHash: sha256('') }));

	record('large-invalid-keeps-previous', previous, 200, previous.body.equals(bytes));

	for (const variant of ['truncated', 'overflow'] as const) {
		const request = signed('PUT', key, {
			data        : large,
			payloadHash : 'STREAMING-AWS4-HMAC-SHA256-PAYLOAD',
			headers     : { 'content-encoding': 'aws-chunked', 'x-amz-decoded-content-length': String(variant === 'overflow' ? large.length - 1 : large.length) },
		});
		const body = encodeChunks(large, request);

		record(`large-${variant}`, await send('PUT', request, variant === 'truncated' ? body.subarray(0, body.lastIndexOf('0;chunk-signature=')) : body), 400);

		const old = await send('GET', signed('GET', key, { payloadHash: sha256('') }));

		record(`large-${variant}-keeps-previous`, old, 200, old.body.equals(bytes));
	}

	const controlOrigin = new URL(input.control);

	if (controlOrigin.hostname !== '127.0.0.1') throw new Error('local_control_required');

	const control = async (action: string, body: unknown) => {
		const response = await fetch(new URL(action, controlOrigin), {
			method  : 'POST',
			headers : { authorization: `Bearer ${input.controlToken}`, 'content-type': 'application/json' },
			body    : JSON.stringify(body),
			signal  : AbortSignal.timeout(7000),
		});

		if (!response.ok) throw new Error('protocol_control_failed');
		await response.arrayBuffer();
	};
	const barrier = `eof-${key}`;

	await control('/fault', { route: 'A', fault: { kind: 'barrier', barrier, method: 'POST', path: `/${input.nativeBucket}/${key}` } });

	const partial = signed('PUT', key, {
		data        : large,
		payloadHash : 'STREAMING-AWS4-HMAC-SHA256-PAYLOAD',
		headers     : { 'content-encoding': 'aws-chunked', 'x-amz-decoded-content-length': String(large.length) },
	});
	const encoded = encodeChunks(large, partial);

	let early = false;

	const uploading = (endpoint.protocol === 'https:' ? httpsRequest : httpRequest)(
		{
			hostname : '127.0.0.1',
			port     : endpoint.port,
			method   : 'PUT',
			path     : partial.url.pathname,
			headers  : { ...partial.headers, 'content-length': String(encoded.length) },
			agent    : false,
			ca,
			servername : 'localhost',
			timeout    : 15000,
		},
		(response) => {
			early = true;

			response.resume();
		},
	);

	uploading.on('error', () => {});
	uploading.on('timeout', () => uploading.destroy());

	const closed = new Promise<void>((resolve) => uploading.once('close', resolve));

	try {
		uploading.write(encoded.subarray(0, encoded.lastIndexOf('0;chunk-signature=')));
		await control('/barrier/wait', { route: 'A', barrier });
		await control('/barrier/release', { route: 'A', barrier });

		const old = await send('GET', signed('GET', key, { payloadHash: sha256('') }));

		record('no-ack-before-eof', old, 200, !early && old.body.equals(bytes));
	} finally {
		uploading.destroy();
		await closed;
	}

	const afterDisconnect = await send('GET', signed('GET', key, { payloadHash: sha256('') }));

	record('disconnect-keeps-previous', afterDisconnect, 200, afterDisconnect.body.equals(bytes));

	return { pass: results.every((r) => r.pass), results, ownedKeys: [...keys] };
}

if (import.meta.main) {
	try {
		const input = (await Bun.stdin.json()) as Input;
		const result = await run(input);

		console.log(JSON.stringify(result));
		process.exitCode = result.pass ? 0 : 1;
	} catch {
		console.error('local_protocol_check_failed');
		process.exitCode = 1;
	}
}
