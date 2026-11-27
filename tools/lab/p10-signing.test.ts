import { expect, test } from 'bun:test';

import { signHeaders, presign } from '../../checks/s3s/sigv4';
import { exactSignature } from './p10-signing';

test('literal-target signer matches the independent established signer on ordinary S3 paths', () => {
	const origin = 'https://localhost:23456';
	const time = new Date('2026-10-30T12:00:00Z');

	for (const path of ['/bucket/plain', '/bucket/%D1%8F%20%2B%252F']) {
		for (const presigned of [false, true]) {
			const input = { method: 'GET', url: origin + path, accessKey: 'test-only', secretKey: 'synthetic-secret', time };
			const established = presigned ? presign(input, 60) : signHeaders(input);
			const exact = exactSignature({ origin, path, method: 'GET', access: input.accessKey, secret: input.secretKey, presigned, time });

			expect(exact.request.signature).toBe(established.signature);
		}
	}

	const literal = exactSignature({ origin, path: '/bucket/a/../b', method: 'GET', access: 'test-only', secret: 'synthetic-secret', time });

	expect(literal.target).toBe('/bucket/a/../b');

	expect(literal.request.signature).not.toBe(
		signHeaders({ method: 'GET', url: origin + '/bucket/b', accessKey: 'test-only', secretKey: 'synthetic-secret', time }).signature,
	);
});
