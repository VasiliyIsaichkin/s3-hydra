import { execFile } from 'node:child_process';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { safeCode, type Call, type Input, type Mode, type Reply, type Target, type Wire } from './p16-result.ts';

export function processEnv(target: Target, ca: string, config: string, mode: Mode): NodeJS.ProcessEnv {
	return {
		...Object.fromEntries(['PATH', 'SystemRoot', 'WINDIR', 'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA'].map((name) => [name, process.env[name]])),
		AWS_ACCESS_KEY_ID           : target.accessKeyId,
		AWS_SECRET_ACCESS_KEY       : target.secretAccessKey,
		AWS_DEFAULT_REGION          : 'us-east-1',
		AWS_EC2_METADATA_DISABLED   : 'true',
		AWS_CA_BUNDLE               : ca,
		AWS_CONFIG_FILE             : config,
		AWS_SHARED_CREDENTIALS_FILE : config + '.credentials',
		AWS_CLI_FILE_ENCODING       : 'UTF-8',
		AWS_CLI_AUTO_PROMPT         : 'off',
		AWS_MAX_ATTEMPTS            : '1',
		...(mode === 'when_required' ? { AWS_REQUEST_CHECKSUM_CALCULATION: 'WHEN_REQUIRED', AWS_RESPONSE_CHECKSUM_VALIDATION: 'WHEN_REQUIRED' } : {}),
		PYTHONUTF8       : '1',
		PYTHONIOENCODING : 'UTF-8',
	};
}

export type ProcessResult = { exit: number | string | null; stdout: string; stderr: string };

export function run(argv: string[], cwd: string, env?: NodeJS.ProcessEnv, stdin?: Buffer): Promise<ProcessResult> {
	return new Promise((resolve) => {
		const child = execFile(
			argv[0],
			argv.slice(1),
			{ cwd, env, timeout: 45000, maxBuffer: 12 * 1024 * 1024, windowsHide: true },
			(error, stdout, stderr) => {
				resolve({ exit: error ? (error.code ?? null) : 0, stdout, stderr });
			},
		);

		if (stdin) child.stdin?.on('error', () => undefined);
		child.stdin?.end(stdin);
	});
}

export function wire(headers: Record<string, string>): Wire {
	const names = Object.keys(headers);
	const payload = headers['x-amz-content-sha256'];

	return {
		checksumHeaders : names.filter((name) => /^x-amz-checksum-(crc32|crc32c|crc64nvme|sha1|sha256)$/.test(name)).sort(),
		trailer         : /^x-amz-checksum-(crc32|crc32c|crc64nvme|sha1|sha256)$/.test(headers['x-amz-trailer'] ?? '') ? headers['x-amz-trailer'] : undefined,
		payload         : /^[0-9a-f]{64}$/i.test(payload ?? '') ? 'SHA256' : /^(UNSIGNED-PAYLOAD|STREAMING-[A-Z0-9-]+)$/.test(payload ?? '') ? payload : undefined,
		checksumMode    : headers['x-amz-checksum-mode'] === 'ENABLED' ? 'ENABLED' : undefined,
		sigV4           : headers.authorization?.startsWith('AWS4-HMAC-SHA256 ') ?? false,
	};
}

export function cliWire(stderr: string) {
	const request = stderr.split(/\r?\n/).findLast((line) => line.includes('Sending http request:')) ?? '';
	const headers = Object.fromEntries(
		[...request.matchAll(/['"](x-amz-(?:checksum-[\w-]+|content-sha256|trailer)|authorization)['"]:\s*b?['"]([^'"]*)/gi)].map(([, name, value]) => [
			name.toLowerCase(),
			value,
		]),
	);

	return wire(headers);
}

const getFlags = {
	Bucket      : '--bucket',
	Key         : '--key',
	Range       : '--range',
	IfMatch     : '--if-match',
	IfNoneMatch : '--if-none-match',
	VersionId   : '--version-id',
};

function getOptions(fields: object, destination: string) {
	return [
		...Object.entries(fields).flatMap(([key, value]) => {
			if (value === undefined) return [];

			const flag = getFlags[key as keyof typeof getFlags];

			if (!flag || typeof value !== 'string') throw new Error('unexpected_get_object_input');
			return [flag, value];
		}),
		destination,
	];
}

function cliFields(fields: object) {
	const result = { ...fields } as { CopySource?: string; PartNumberMarker?: string | number };

	if (result.CopySource) result.CopySource = decodeURIComponent(result.CopySource);
	if (typeof result.PartNumberMarker === 'string') result.PartNumberMarker = Number(result.PartNumberMarker);
	return result;
}

export async function cliDriver(input: Input, target: Target, mode: Mode, secret?: string) {
	const config = join(input.directory, 'p16-config');

	await writeFile(config, '[default]\ns3 =\n    addressing_style = path\n');

	const env = processEnv({ ...target, secretAccessKey: secret ?? target.secretAccessKey }, input.ca, config, mode);
	const child = (args: string[], stdin?: Buffer) =>
		run([input.aws, '--endpoint-url', target.endpoint, '--no-cli-pager', '--no-cli-auto-prompt', ...args], input.directory, env, stdin);
	const bodyPath = join(input.directory, 'cli-body');
	const dataPath = join(input.directory, 'cli-download');
	const fieldsPath = join(input.directory, 'cli-request.json');

	const call: Call = async (operation, fields, body) => {
		const isGet = operation === 'get-object';
		const args = ['--debug', '--output', 'json', '--no-paginate', 's3api', operation];

		if (isGet) args.push(...getOptions(fields, dataPath));
		else {
			await writeFile(fieldsPath, JSON.stringify(cliFields(fields)));
			args.push('--cli-input-json', 'file://' + fieldsPath);

			if (body) {
				if (!Buffer.isBuffer(body)) throw new Error('file_body_required');
				await writeFile(bodyPath, body);
				args.push('--body', bodyPath);
			}
		}

		const result = await child(args);
		const status = [...result.stderr.matchAll(/HTTP\/1\.[01]"\s+(\d{3})\b/g)].at(-1)?.[1];
		const error = result.stderr.match(/An error occurred \(([a-zA-Z0-9_]+)\)(?: when calling|:)/);

		return {
			operation,
			status : status ? Number(status) : null,
			code   : safeCode(error?.[1]) ?? (result.exit === 0 ? undefined : 'CliProcessError'),
			wire   : cliWire(result.stderr),
			body   : result.exit === 0 && isGet ? await readFile(dataPath) : undefined,
			fields : result.exit === 0 && result.stdout.trim() ? (JSON.parse(result.stdout) as Reply['fields']) : {},
		};
	};

	return { child, call };
}
