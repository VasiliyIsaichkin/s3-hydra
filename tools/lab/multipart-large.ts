import { createHash } from 'node:crypto';
import { readFile, writeFile, mkdir, statfs } from 'node:fs/promises';
import { join } from 'node:path';

import { signHeaders } from '../../checks/s3s/sigv4';
import { oracleBlock } from './large-generator';
import { largeHttp } from './large-http';
import { sampleResources, registerLargeChild } from './large-resources';
import { root } from './model';
import { protocolTransport } from './protocol-wire';
import { assertResources } from './resources';
import { docker, readManifest } from './system';

type Input = {
	phase           : 'upload' | 'verify';
	runId           : string;
	bucket          : string;
	key             : string;
	access          : string;
	secret          : string;
	sourceAccess    : string;
	sourceSecret    : string;
	uploadId        : string;
	sourceBUploadId : string;
	seed            : number;
	expectedSha?    : string;
};

const size = 6442450944,
	partSize = 8 * 1024 * 1024,
	totalParts = 768;

export async function runLarge(input: Input) {
	if (!/^[0-9a-f-]{36}$/.test(input.runId) || !/^t08-large-[0-9a-f-]{36}$/.test(input.key) || !/^[0-9a-f-]{36}$/.test(input.bucket))
		throw new Error('large_scope');

	const manifest = await readManifest(input.runId);

	if (manifest.profile !== 'site' || manifest.sourceFixture !== 'minio') throw new Error('large_fixture_required');
	await assertResources(manifest);
	await registerLargeChild(input.runId, input.phase);

	const directory = join(root, '.local/results', manifest.runId);

	await mkdir(directory, { recursive: true });

	const ca = await readFile(join(manifest.directory, 'private/ca.crt'));
	const endpoint = new URL(`https://localhost:${manifest.ports.s3Lb}`);
	const send = protocolTransport(endpoint, ca, 5400000);
	const http = largeHttp(ca);
	const progress = async (value: Record<string, unknown>) =>
		writeFile(join(directory, 'p08-large-progress.json'), JSON.stringify({ phase: input.phase, at: new Date().toISOString(), ...value }));
	const url = (origin: string, bucket: string) => new URL(`/${bucket}/${input.key}`, origin);
	const signed = (method: string, target: URL, body = Buffer.alloc(0)) =>
		signHeaders({ method, url: target, body, accessKey: input.access, secretKey: input.secret });
	const toggle = async (route: 'edge-A' | 'edge-B', enabled: boolean) => {
		const r = await fetch(`http://127.0.0.1:${manifest.ports.toxiproxy}/proxies/${route}`, {
			method  : 'POST',
			headers : { 'content-type': 'application/json' },
			body    : JSON.stringify({ enabled }),
			signal  : AbortSignal.timeout(5000),
			proxy   : '',
		});

		if (!r.ok) throw new Error('large_fault_control');
	};
	const start = performance.now();
	const finishSamples = await sampleResources(manifest);

	try {
		if (input.phase === 'upload') {
			const fs = await statfs(root);
			const windowsFree = fs.bavail * fs.bsize;
			const dockerDisks = await Promise.all(
				[
					['pg', '/var/lib/postgresql'],
					['s3a', '/data'],
					['s3b', '/data'],
				].map(async ([role, path]) => {
					const disk = await docker(['exec', `${manifest.project}-${role}`, 'df', '-Pk', path]);
					const line = disk.trim().split('\n').at(-1)!.trim().split(/\s+/);

					return { role, freeBytes: Number(line[3]) * 1024 };
				}),
			);
			const dockerFree = Math.min(...dockerDisks.map((d) => d.freeBytes));

			if (windowsFree < 40 * 1024 ** 3 || !Number.isFinite(dockerFree) || dockerFree < 40 * 1024 ** 3) {
				await progress({ status: 'NOT_RUN', windowsFree, dockerFree });

				throw new Error('large_40GiB_preflight');
			}

			await progress({ status: 'oracle', windowsFree, dockerFree });

			const oracle = createHash('sha256');

			for (let block = 0; block < size / 65536; block++) {
				oracle.update(oracleBlock(input.seed, block));

				if (block % 4096 === 0) {
					await progress({ status: 'oracle', bytes: block * 65536 });
					await Bun.sleep(0);
				}
			}

			const expectedSha = oracle.digest('hex');
			const target = url(endpoint.origin, input.bucket);
			const uploadId = input.uploadId;

			if (!/^[0-9a-f-]{36}$/.test(uploadId) || !input.sourceBUploadId || input.sourceBUploadId.length > 2048) throw new Error('large_upload_identity');

			const parts: { number: number; etag: string }[] = [];
			const uploadStart = performance.now();

			try {
				for (let number = 1; number <= totalParts; number += 2) {
					if (number === 753) {
						const source = manifest.sources.find((s) => s.route === 'B')!;
						const list = url(source.origin, source.bucket);

						list.searchParams.set('uploadId', input.sourceBUploadId);
						list.searchParams.set('max-parts', '1000');

						const nativeSend = protocolTransport(new URL(source.origin), ca, 5000);
						const until = performance.now() + 5000;

						let count = 0;
						let ready = false;

						while (performance.now() < until) {
							const reply = await nativeSend(
								'GET',
								signHeaders({ method: 'GET', url: list, accessKey: input.sourceAccess, secretKey: input.sourceSecret }),
							);

							if (reply.status !== 200) throw new Error('large_before_fault_list_failed');

							const numbers = [...reply.body.toString().matchAll(/<PartNumber>(\d+)<\/PartNumber>/g)].map((m) => Number(m[1]));
							count = numbers.length;

							if (count === 752 && numbers.every((n, i) => n === i + 1)) {
								ready = true;
								break;
							}

							await Bun.sleep(20);
						}

						await progress({ status: 'before-fault', nativeBParts: count });

						if (!ready) throw new Error('large_before_fault_anchor_incomplete');
						await toggle('edge-B', false);
					}

					const batch = await Promise.all(
						[number, number + 1].map(async (n) => {
							const to = new URL(target);

							to.searchParams.set('uploadId', uploadId);
							to.searchParams.set('partNumber', String(n));

							return { number: n, etag: await http.part(to, input, input.seed, (n - 1) * partSize, partSize) };
						}),
					);

					parts.push(...batch);

					if (number % 32 === 1) await progress({ status: 'upload', parts: parts.length, totalParts, bytes: parts.length * partSize });
				}

				const xml = Buffer.from(
					`<CompleteMultipartUpload>${parts.map((p) => `<Part><PartNumber>${p.number}</PartNumber><ETag>${p.etag.replaceAll('"', '&quot;')}</ETag></Part>`).join('')}</CompleteMultipartUpload>`,
				);
				const complete = new URL(target);

				complete.searchParams.set('uploadId', uploadId);
				await progress({ status: 'complete', parts: parts.length });

				const completeStart = performance.now();
				const completed = await send('POST', signed('POST', complete, xml), xml);

				if (completed.status !== 200 || !completed.body.includes('<CompleteMultipartUploadResult')) throw new Error('large_complete_failed');
				await progress({ status: 'acked', expectedSha, bytes: size });

				return {
					status : 'PASS',
					phase  : 'upload',
					bytes  : size,
					parts  : parts.length,
					partSize,
					clientConcurrency       : 2,
					beforeFaultNativeBParts : 752,
					faultAtPart             : 753,
					generatorChunkBytes     : 65536,
					expectedSha,
					uploadId,
					windowsFree,
					dockerFree,
					dockerDisks,
					uploadMs   : performance.now() - uploadStart,
					completeMs : performance.now() - completeStart,
					totalMs    : performance.now() - start,
					resources  : await finishSamples(),
				};
			} finally {
				await toggle('edge-B', true);
			}
		}

		if (!input.expectedSha || !/^[a-f0-9]{64}$/.test(input.expectedSha)) throw new Error('large_expected_oracle_missing');

		const raw = [];

		for (const source of manifest.sources) {
			await progress({ status: 'raw-read', source: source.route });
			raw.push(await http.get(url(source.origin, source.bucket), { access: input.sourceAccess, secret: input.sourceSecret }, size, input.expectedSha));
		}

		await toggle('edge-A', false);

		let failover;

		try {
			await progress({ status: 'hydra-failover-B' });
			failover = await http.get(url(endpoint.origin, input.bucket), input, size, input.expectedSha);
		} finally {
			await toggle('edge-A', true);
		}

		await progress({ status: 'verified', bytes: size });

		return { status: 'PASS', phase: 'verify', raw, failover, totalMs: performance.now() - start, resources: await finishSamples() };
	} catch (error) {
		const code = error instanceof Error && /^large_[a-z0-9_]{1,70}$/.test(error.message) ? error.message : 'large_case_failed';
		const resources = await finishSamples().catch(() => ({ complete: false, errors: ['resource_evidence_failed'] }));
		const failure = { status: code === 'large_40GiB_preflight' ? 'NOT_RUN' : 'FAIL', phase: input.phase, error: code, resources };

		await writeFile(join(directory, `p08-large-phase-${input.phase}.json`), JSON.stringify(failure, null, 2));

		return failure;
	} finally {
		http.close();
		await finishSamples().catch(() => undefined);
	}
}

if (import.meta.main) {
	try {
		const result = await runLarge((await Bun.stdin.json()) as Input);

		console.log(JSON.stringify(result));

		if (result.status !== 'PASS') process.exitCode = 1;
	} catch {
		console.log(JSON.stringify({ status: 'FAIL', error: 'large_case_failed; see progress and owned runtime evidence' }));
		process.exitCode = 1;
	}
}
