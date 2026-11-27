import { readFile } from 'node:fs/promises';

import { signHeaders, presign, sha256 } from '../../checks/s3s/sigv4';
import { encodeChunks } from '../../checks/s3s/streaming';
import { protocolTransport, type ProtocolReply } from './protocol-wire';

type Input = { endpoint: string; bucket: string; key: string; access: string; secret: string; caPath: string };

export async function multipartProtocol(input: Input) {
	if (!/^s08-[0-9a-f-]{36}$/.test(input.key) || !/^[0-9a-f-]{36}$/.test(input.bucket)) throw new Error('multipart_protocol_scope');

	const endpoint = new URL(input.endpoint);
	const send = protocolTransport(endpoint, await readFile(input.caPath));
	const results: { name: string; expected: number[]; actual: number; code?: string; pass: boolean }[] = [];
	const record = (name: string, r: ProtocolReply, expected: number[], expectedCode?: string) => {
		const code = /<Code>([A-Za-z0-9]+)<\/Code>/.exec(r.body.toString())?.[1];

		results.push({ name, expected, actual: r.status, code, pass: expected.includes(r.status) && (!expectedCode || code === expectedCode) });
	};
	const data = Buffer.alloc(65536 + 1024, 61);
	const signed = (
		method  : string,
		key     : string,
		query   : Record<string, string> = {},
		headers : Record<string, string> = {},
		payload : Buffer = Buffer.alloc(0),
		time?   : Date,
		stream? : string,
	) => {
		const url = new URL(endpoint);
		url.pathname = `/${input.bucket}/${key}`;

		for (const [name, value] of Object.entries(query)) url.searchParams.set(name, value);
		return { method, url, headers, body: payload, accessKey: input.access, secretKey: input.secret, time, payloadHash: stream ?? sha256(payload) };
	};

	for (const variant of [
		'presigned',
		'expired',
		'key',
		'upload',
		'number',
		'query',
		'header',
		'body',
		'stream',
		'final-chunk',
		'trailer',
		'bad-trailer',
		'bad-checksum-trailer',
		'bad-checksum-header',
		'mismatched-algorithm',
		'mismatched-trailer',
		'conflicting-header-trailer',
		'incomplete',
		'presigned-stream',
	] as const) {
		const key = `${input.key}-${variant}`;
		const created = await send(
			'POST',
			signHeaders(
				signed(
					'POST',
					key,
					{ uploads: '' },
					variant.startsWith('bad-checksum-') || variant.startsWith('mismatched-') || variant === 'conflicting-header-trailer'
						? { 'x-amz-checksum-algorithm': 'SHA256' }
						: {},
				),
			),
			Buffer.alloc(0),
		);

		if (created.status !== 200) {
			record(`${variant}-create`, created, [200]);

			return { pass: false, results };
		}

		const upload = /<UploadId>([^<]+)<\/UploadId>/.exec(created.body.toString())?.[1];

		if (!upload || !/^[0-9a-f-]{36}$/.test(upload)) throw new Error('multipart_protocol_upload_id');
		try {
			const query = { uploadId: upload, partNumber: '1' };

			if (variant === 'mismatched-algorithm') {
				const request = signHeaders(
					signed(
						'PUT',
						key,
						query,
						{ 'x-amz-checksum-algorithm': 'CRC32', 'x-amz-checksum-sha256': Buffer.from(sha256(data), 'hex').toString('base64') },
						data,
					),
				);

				record(variant, await send('PUT', request, data), [400], 'InvalidRequest');
				continue;
			}

			if (variant === 'mismatched-trailer' || variant === 'conflicting-header-trailer') {
				const name = variant === 'mismatched-trailer' ? 'x-amz-checksum-crc32' : 'x-amz-checksum-sha256';
				const headers = {
					'content-encoding'             : 'aws-chunked',
					'x-amz-decoded-content-length' : String(data.length),
					'x-amz-trailer'                : name,
					...(variant === 'conflicting-header-trailer' ? { 'x-amz-checksum-sha256': Buffer.alloc(32).toString('base64') } : {}),
				};
				const request = signHeaders(signed('PUT', key, query, headers, data, undefined, 'STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER'));
				// CRC32 reference bit-loop over the fixed 66560-byte payload.
				const digest = variant === 'mismatched-trailer' ? 'hzQoAA==' : Buffer.from(sha256(data), 'hex').toString('base64');
				const body = encodeChunks(data, request, 65536, { [name]: digest });

				record(variant, await send('PUT', request, body), [400], variant === 'mismatched-trailer' ? 'InvalidRequest' : 'BadDigest');
				continue;
			}

			if (['stream', 'final-chunk', 'trailer', 'bad-trailer', 'bad-checksum-trailer', 'incomplete', 'presigned-stream'].includes(variant)) {
				const trailer = variant === 'trailer' || variant === 'bad-trailer' || variant === 'bad-checksum-trailer';
				const payloadHash = `STREAMING-AWS4-HMAC-SHA256-PAYLOAD${trailer ? '-TRAILER' : ''}`;
				const headers = {
					'content-encoding'             : 'aws-chunked',
					'x-amz-decoded-content-length' : String(data.length),
					...(trailer ? { 'x-amz-trailer': 'x-amz-checksum-sha256' } : {}),
				};
				const input = signed('PUT', key, query, headers, data, undefined, payloadHash);
				const request = variant === 'presigned-stream' ? presign(input) : signHeaders(input);

				let body = encodeChunks(
					data,
					request,
					65536,
					trailer
						? {
								'x-amz-checksum-sha256':
									variant === 'bad-checksum-trailer'
										? Buffer.alloc(32).toString('base64')
										: Buffer.from(sha256(data), 'hex').toString('base64'),
							}
						: undefined,
				);

				if (variant === 'final-chunk') {
					const at = body.lastIndexOf('0;chunk-signature=') + '0;chunk-signature='.length;
					body[at] ^= 1;
				}

				if (variant === 'bad-trailer') {
					const at = body.indexOf('x-amz-checksum-sha256:') + 'x-amz-checksum-sha256:'.length;
					body[at] ^= 1;
				}

				if (variant === 'incomplete') body = body.subarray(0, body.length - 12);

				record(
					variant,
					await send('PUT', request, body),
					variant === 'presigned-stream' ? [501] : ['stream', 'trailer'].includes(variant) ? [200] : [400, 403],
					variant === 'bad-checksum-trailer' ? 'BadDigest' : undefined,
				);
			} else if (variant === 'bad-checksum-header') {
				const request = presign(signed('PUT', key, query, { 'x-amz-checksum-sha256': Buffer.alloc(32).toString('base64') }, data), 60);

				record(variant, await send('PUT', request, data), [400], 'BadDigest');
			} else {
				const request = presign(
					signed('PUT', key, query, { 'x-hydra-required': 'original' }, data, variant === 'expired' ? new Date(Date.now() - 3600000) : undefined),
					60,
				);

				if (variant === 'key') request.url.pathname += '-tampered';
				if (variant === 'upload') request.url.searchParams.set('uploadId', crypto.randomUUID());
				if (variant === 'number') request.url.searchParams.set('partNumber', '2');
				if (variant === 'query') request.url.searchParams.set('untrusted', '1');
				if (variant === 'header') request.headers['x-hydra-required'] = 'changed';

				const body = Buffer.from(data);

				if (variant === 'body') body[0] ^= 1;
				record(variant, await send('PUT', request, body), variant === 'presigned' ? [200] : variant === 'body' ? [400, 403] : [403]);
			}
		} finally {
			record(`${variant}-abort`, await send('DELETE', signHeaders(signed('DELETE', key, { uploadId: upload }))), [204]);
		}
	}

	return { pass: results.every((r) => r.pass), results };
}

if (import.meta.main) {
	try {
		const result = await multipartProtocol((await Bun.stdin.json()) as Input);

		console.log(JSON.stringify(result));
		process.exitCode = result.pass ? 0 : 1;
	} catch {
		console.log(JSON.stringify({ pass: false, results: [], error: 'multipart_protocol_failed' }));
		console.error('multipart_protocol_failed');
		process.exitCode = 1;
	}
}
