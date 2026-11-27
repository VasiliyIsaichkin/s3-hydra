import {
	AbortMultipartUploadCommand,
	CompleteMultipartUploadCommand,
	CopyObjectCommand,
	CreateBucketCommand,
	CreateMultipartUploadCommand,
	DeleteObjectCommand,
	GetBucketVersioningCommand,
	GetObjectCommand,
	GetObjectLegalHoldCommand,
	GetObjectLockConfigurationCommand,
	HeadObjectCommand,
	ListMultipartUploadsCommand,
	ListObjectsV2Command,
	ListObjectVersionsCommand,
	ListPartsCommand,
	PutBucketVersioningCommand,
	PutObjectCommand,
	PutObjectLegalHoldCommand,
	S3Client,
	UploadPartCommand,
	UploadPartCopyCommand,
} from '@aws-sdk/client-s3';
import { getSignedUrl } from '@aws-sdk/s3-request-presigner';

import { wire } from './p16-process.ts';
import { safeCode, type Call, type Mode, type Reply, type Target, type Wire } from './p16-result.ts';

const commands = {
	'create-bucket'                 : CreateBucketCommand,
	'put-object-legal-hold'         : PutObjectLegalHoldCommand,
	'put-object'                    : PutObjectCommand,
	'get-object'                    : GetObjectCommand,
	'head-object'                   : HeadObjectCommand,
	'delete-object'                 : DeleteObjectCommand,
	'copy-object'                   : CopyObjectCommand,
	'list-objects-v2'               : ListObjectsV2Command,
	'create-multipart-upload'       : CreateMultipartUploadCommand,
	'upload-part'                   : UploadPartCommand,
	'upload-part-copy'              : UploadPartCopyCommand,
	'list-parts'                    : ListPartsCommand,
	'list-multipart-uploads'        : ListMultipartUploadsCommand,
	'complete-multipart-upload'     : CompleteMultipartUploadCommand,
	'abort-multipart-upload'        : AbortMultipartUploadCommand,
	'get-bucket-versioning'         : GetBucketVersioningCommand,
	'put-bucket-versioning'         : PutBucketVersioningCommand,
	'list-object-versions'          : ListObjectVersionsCommand,
	'get-object-lock-configuration' : GetObjectLockConfigurationCommand,
	'get-object-legal-hold'         : GetObjectLegalHoldCommand,
};

export function sdkDriver(target: Target, mode: Mode, secret?: string) {
	const client = new S3Client({
		endpoint       : target.endpoint,
		region         : 'us-east-1',
		forcePathStyle : true,
		maxAttempts    : 1,
		credentials    : { accessKeyId: target.accessKeyId, secretAccessKey: secret ?? target.secretAccessKey },
		...(mode === 'when_required' ? ({ requestChecksumCalculation: 'WHEN_REQUIRED', responseChecksumValidation: 'WHEN_REQUIRED' } as const) : {}),
	});

	let lastWire: Wire | undefined;

	const transport = client.config.requestHandler;
	const send = transport.handle.bind(transport);

	transport.handle = (request, options) => {
		lastWire = wire(request.headers);

		return send(request, options);
	};

	const call: Call = async (operation, fields, body) => {
		lastWire = undefined;

		let status: number | null = null;

		try {
			type Command = Parameters<S3Client['send']>[0];

			const Command = commands[operation] as new (input: never) => Command;
			const command = new Command({ ...fields, ...(body ? { Body: body } : {}) } as never);
			const response = (await client.send(command, { abortSignal: AbortSignal.timeout(40000) })) as Reply['fields'] & {
				$metadata : { httpStatusCode?: number };
				Body?     : { transformToByteArray(): Promise<Uint8Array> };
			};

			status = response.$metadata.httpStatusCode ?? null;

			const data = 'Body' in response && response.Body ? Buffer.from(await response.Body.transformToByteArray()) : undefined;

			return { operation, status, body: data, wire: lastWire, fields: response as Reply['fields'] };
		} catch (error) {
			const failed = error as { Code?: string; name?: string; $metadata?: { httpStatusCode?: number } };

			return { operation, status: failed.$metadata?.httpStatusCode ?? status, code: safeCode(failed.Code ?? failed.name), wire: lastWire, fields: {} };
		}
	};

	function sign(method: 'get' | 'put' | 'upload-part', Key: string, expiresIn = 30, UploadId?: string) {
		const fields = { Bucket: target.bucket, Key };

		if (method === 'get') return getSignedUrl(client, new GetObjectCommand(fields), { expiresIn });
		if (method === 'put') return getSignedUrl(client, new PutObjectCommand(fields), { expiresIn });
		return getSignedUrl(client, new UploadPartCommand({ ...fields, UploadId, PartNumber: 1 }), { expiresIn });
	}

	return { call, sign, close: () => client.destroy() };
}
