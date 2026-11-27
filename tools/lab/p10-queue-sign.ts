import assert from 'node:assert/strict';

import { signHeaders } from '../../checks/s3s/sigv4';

// Private IPC only: the signed headers are consumed by the Rust test, never logged.
const input = JSON.parse(await Bun.stdin.text()) as {
	method      : string;
	bucket      : string;
	key         : string;
	accessKey   : string;
	secretKey   : string;
	region      : string;
	copySource? : string | null;
};

assert(['PUT', 'DELETE'].includes(input.method) && /^[0-9a-f-]{36}$/.test(input.bucket) && /^s10-queue-[a-z0-9-]+$/.test(input.key));

const headers: Record<string, string> = { 'content-length': '0' };

if (input.copySource) {
	assert(input.method === 'PUT' && /^\/[0-9a-f-]{36}\/s10-[a-z0-9-]+$/.test(input.copySource));
	headers['x-amz-copy-source'] = input.copySource;
}

console.log(JSON.stringify(signHeaders({ ...input, url: `http://localhost/${input.bucket}/${input.key}`, body: '', headers }).headers));
