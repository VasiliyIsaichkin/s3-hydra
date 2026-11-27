import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import type { Readable } from 'node:stream';

export type Target = { endpoint: string; bucket: string; accessKeyId: string; secretAccessKey: string };
export type Mode = 'default' | 'when_required';
export type Input = {
	directory  : string;
	ca         : string;
	aws        : string;
	restic     : string;
	siteOne    : Target;
	siteTwo    : Target;
	native     : Target;
	nativeLock : Target;
};

export type Operation =
	| 'create-bucket'
	| 'put-object-legal-hold'
	| 'put-object'
	| 'get-object'
	| 'head-object'
	| 'delete-object'
	| 'copy-object'
	| 'list-objects-v2'
	| 'create-multipart-upload'
	| 'upload-part'
	| 'upload-part-copy'
	| 'list-parts'
	| 'list-multipart-uploads'
	| 'complete-multipart-upload'
	| 'abort-multipart-upload'
	| 'get-bucket-versioning'
	| 'put-bucket-versioning'
	| 'list-object-versions'
	| 'get-object-lock-configuration'
	| 'get-object-legal-hold';

export type Part = { PartNumber?: number; ETag?: string; ChecksumCRC32?: string; ChecksumCRC64NVME?: string };
export type Reply = {
	operation? : Operation;
	status     : number | null;
	code?      : string;
	body?      : Buffer;
	wire?      : Wire;
	fields     : {
		ETag?                    : string;
		VersionId?               : string;
		ContentType?             : string;
		ContentLength?           : number;
		ContentRange?            : string;
		DeleteMarker?            : boolean;
		Metadata?                : Record<string, string>;
		Contents?                : { Key?: string }[];
		IsTruncated?             : boolean;
		NextContinuationToken?   : string;
		UploadId?                : string;
		Uploads?                 : { Key?: string; UploadId?: string }[];
		NextKeyMarker?           : string;
		NextVersionIdMarker?     : string;
		NextUploadIdMarker?      : string;
		NextPartNumberMarker?    : string | number;
		Parts?                   : Part[];
		CopyPartResult?          : Part;
		CopyObjectResult?        : { ETag?: string };
		Status?                  : string;
		Versions?                : { VersionId?: string; Key?: string; IsLatest?: boolean }[];
		DeleteMarkers?           : { VersionId?: string; IsLatest?: boolean }[];
		ObjectLockConfiguration? : { ObjectLockEnabled?: string };
		LegalHold?               : { Status?: string };
		ChecksumCRC32?           : string;
		ChecksumCRC64NVME?       : string;
	};
};

export type Wire = {
	checksumHeaders : string[];
	trailer?        : string;
	payload?        : string;
	checksumMode?   : string;
	sigV4           : boolean;
};

export type Call = (operation: Operation, fields: object, body?: Buffer | Readable) => Promise<Reply>;

export type Case = { id: string; expected: string; pass: boolean; actual: unknown };
export type Check = (id: string, expected: string, work: () => Promise<unknown>) => Promise<void>;

export class Observation extends Error {
	readonly actual: unknown;

	constructor(actual: unknown) {
		super('observation_differs');
		this.actual = actual;
	}
}

export function observed(reply: Reply) {
	return { operation: reply.operation, status: reply.status, code: reply.code, wire: reply.wire };
}

export function expectReply(reply: Reply, status: number, code?: string) {
	if (reply.status !== status || (code && reply.code !== code) || (status < 300 && reply.code)) throw new Observation(observed(reply));
	return reply.fields;
}

export function expectedHash(reply: Reply, bytes: Buffer, status = 200) {
	expectReply(reply, status);

	const expected = sha256(bytes);
	const actual = reply.body && sha256(reply.body);

	if (actual !== expected) throw new Observation({ expectedSha256: expected, actualSha256: actual, bytes: reply.body?.length });
	return actual;
}

export function expectMetadata(reply: Reply, expected: Record<string, string>) {
	const metadata = expectReply(reply, 200).Metadata;
	const entries = Object.entries(metadata ?? {});
	const normalized = Object.fromEntries(entries.map(([name, value]) => [name.toLowerCase(), value]));

	if (Object.keys(normalized).length !== entries.length || !isDeepStrictEqual(normalized, expected)) throw new Observation({ ...observed(reply), metadata });
	return { metadata, normalized };
}

export function safeCode(raw: unknown) {
	return typeof raw === 'string' && /^[a-zA-Z0-9_]{1,70}$/.test(raw) ? raw : undefined;
}

export function recorder(target: Case[], prefix: string): Check {
	return async (id, expected, work) => {
		const full = prefix + ':' + id;

		assert(!target.some((row) => row.id === full), 'duplicate_case');

		try {
			target.push({ id: full, expected, pass: true, actual: await work() });
		} catch (error) {
			const cause = error as NodeJS.ErrnoException;
			const assertion = cause?.code === 'ERR_ASSERTION' ? cause.stack?.match(/\b(p16-[a-z-]+\.ts:\d+):\d+/)?.[1] : undefined;
			const actual = error instanceof Observation ? error.actual : { code: safeCode(cause?.code) ?? 'CHECK_FAILED', assertion };

			target.push({ id: full, expected, pass: false, actual });
		}
	};
}

export function sha256(bytes: Buffer) {
	return createHash('sha256').update(bytes).digest('hex');
}

export function copySource(bucket: string, key: string) {
	return bucket + '/' + key.split('/').map(encodeURIComponent).join('/');
}
