import { canonicalQuery, hmac, sha256, type SignedRequest } from '../../checks/s3s/sigv4';

// Independent test signer for a literal S3 request-target. URL must not erase
// dot segments before either signing or sending; production uses s3s verification.
type Input = { origin: string; method: string; path: string; access: string; secret: string; body?: Buffer; presigned?: boolean; time?: Date };

export function exactSignature(input: Input): { request: SignedRequest; target: string } {
	if (!input.path.startsWith('/') || /[\u0000-\u0020\u007f?#]/.test(input.path)) throw new Error('exact_signature_path');

	const url = new URL(input.origin);
	const amzDate = (input.time ?? new Date()).toISOString().replace(/[:-]|\.\d{3}/g, '');
	const scope = `${amzDate.slice(0, 8)}/us-east-1/s3/aws4_request`;
	const signingKey = hmac(hmac(hmac(hmac(`AWS4${input.secret}`, amzDate.slice(0, 8)), 'us-east-1'), 's3'), 'aws4_request');
	const headers: Record<string, string> = { host: url.host };
	const payload = input.presigned ? 'UNSIGNED-PAYLOAD' : sha256(input.body ?? '');
	const query = new URLSearchParams();

	if (input.presigned) {
		for (const [name, value] of Object.entries({
			'X-Amz-Algorithm'     : 'AWS4-HMAC-SHA256',
			'X-Amz-Credential'    : `${input.access}/${scope}`,
			'X-Amz-Date'          : amzDate,
			'X-Amz-Expires'       : '60',
			'X-Amz-SignedHeaders' : 'host',
		}))
			query.set(name, value);
	} else {
		headers['x-amz-date'] = amzDate;
		headers['x-amz-content-sha256'] = payload;
	}

	const encode = (part: string) => encodeURIComponent(decodeURIComponent(part)).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
	const canonicalPath = input.path.split('/').map(encode).join('/');
	const names = Object.keys(headers).sort();
	const canonical = [
		input.method,
		canonicalPath,
		canonicalQuery(query),
		names.map((name) => `${name}:${headers[name]}\n`).join(''),
		names.join(';'),
		payload,
	].join('\n');
	const signature = hmac(signingKey, ['AWS4-HMAC-SHA256', amzDate, scope, sha256(canonical)].join('\n')).toString('hex');

	if (input.presigned) query.set('X-Amz-Signature', signature);
	else headers.authorization = `AWS4-HMAC-SHA256 Credential=${input.access}/${scope}, SignedHeaders=${names.join(';')}, Signature=${signature}`;

	const search = canonicalQuery(query);

	return { request: { url, headers, signature, scope, amzDate, signingKey }, target: input.path + (search ? `?${search}` : '') };
}
