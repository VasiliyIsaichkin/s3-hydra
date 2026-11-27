import type { IncomingHttpHeaders } from 'node:http';

import { signHeaders } from '../../checks/s3s/sigv4';

export type FixtureKeys = { accessKey: string; secretKey: string };

/** Deliberately noncompliant test source with independently valid SigV4. */
export function withoutDestinationCondition(
	method  : string,
	path    : string,
	headers : IncomingHttpHeaders,
	body    : Buffer,
	keys    : FixtureKeys,
): Record<string, string> {
	if (!['PUT', 'POST'].includes(method) || String(headers['content-encoding'] ?? '').includes('aws-chunked')) throw new Error('late_resign_form_unsupported');

	const clean: Record<string, string> = {};

	for (const [name, value] of Object.entries(headers)) {
		if (['authorization', 'x-amz-date', 'x-amz-content-sha256', 'if-match', 'if-none-match', 'transfer-encoding'].includes(name)) continue;
		if (Array.isArray(value)) clean[name] = value.join(',');
		else if (value !== undefined) clean[name] = value;
	}

	clean['content-length'] = String(body.length);

	return signHeaders({ method, url: `http://${clean.host}${path}`, ...keys, body, headers: clean }).headers;
}
