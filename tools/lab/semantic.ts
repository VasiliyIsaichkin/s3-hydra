import { createServer, request, type IncomingMessage, type ServerResponse } from 'node:http';
import { Transform } from 'node:stream';

import { withoutDestinationCondition, type FixtureKeys } from './late-auth';
import { MetadataFixture, type MetadataConfiguration } from './metadata-fixture';
import { NativeCreateReceipts, type CreateReceipt } from './native-create-receipts';
import { PolicyFixture } from './policy-fixture';

export type Fault = {
	kind:
		| 'barrier'
		| 'response-barrier'
		| 'response-body-barrier'
		| 'buffered-late'
		| 'embedded-error'
		| 'delay'
		| 'status'
		| 'reset'
		| 'reset-body'
		| 'ignored-condition'
		| 'stale-list'
		| 'corrupt-response'
		| 'lost-response-after-commit'
		| 'response-override';
	barrier?                    : string;
	delayMs?                    : number;
	afterBytes?                 : number;
	status?                     : number;
	retryAfter?                 : string;
	errorCode?                  : 'InternalError' | 'SlowDown';
	method?                     : string;
	path?                       : string;
	queryKey?                   : string;
	queryValue?                 : string;
	responseStatus?             : 200 | 206;
	responseHeaders?            : Record<string, string>;
	copyCondition?              : string;
	range?                      : string;
	ignoreDestinationCondition? : boolean;
};

type Barrier = { reached: boolean; resolve: () => void; wait: Promise<void> };

export function abortUpstream(incoming: IncomingMessage, response: ServerResponse): void {
	if (response.writableEnded || response.destroyed) return;
	incoming.socket.destroy();
}

function validResponseOverride(fault: Fault): boolean {
	if (fault.kind !== 'response-override') return true;
	if (fault.responseStatus !== undefined && ![200, 206].includes(fault.responseStatus)) return false;

	const entries = Object.entries(fault.responseHeaders ?? {});

	if (entries.length > 3 || (fault.responseStatus === undefined && entries.length === 0)) return false;
	return entries.every(
		([name, value]) =>
			['etag', 'content-range', 'content-length', 'last-modified'].includes(name) &&
			typeof value === 'string' &&
			value.length <= 256 &&
			!/[\r\n]/.test(value),
	);
}

export class SemanticProxy {
	private metadataFixture = new MetadataFixture();
	configureMetadataFixture(config: MetadataConfiguration | null): void {
		this.metadataFixture.configure(config);
	}
	private policyFixture = new PolicyFixture();
	configurePolicyFixture(enabled: boolean): void {
		this.policyFixture.configure(enabled);
		this.append({ event: enabled ? 'controlled_policy_fixture_enabled' : 'controlled_policy_fixture_disabled' });
	}
	origin = '';
	readonly counters = {
		requests                    : 0,
		forwardedRequests           : 0,
		completedResponses          : 0,
		requestWireBodyBytes        : 0,
		responseBodyBytes           : 0,
		controlledPolicyResponses   : 0,
		controlledMetadataResponses : 0,
		watchedPaths                : {} as Record<string, Record<string, number>>,
		operations                  : { create: 0, part: 0, complete: 0, listParts: 0, get: 0, head: 0, put: 0, delete: 0, list: 0, abort: 0, other: 0 },
		methods                     : { GET: 0, HEAD: 0, PUT: 0, POST: 0, DELETE: 0, PATCH: 0, OPTIONS: 0, OTHER: 0 },
	};
	events: {
		event              : string;
		kind?              : string;
		barrier?           : string;
		callId?            : string;
		frontendRequestId? : string;
		path?              : string;
		method?            : string;
		status?            : number;
		code?              : string;
	}[] = [];
	private fault?: Fault;
	private barriers = new Map<string, Barrier>();
	private cachedList?: { body: Buffer; status: number; headers: IncomingMessage['headers'] };
	private server = createServer((incoming, response) => {
		this.forward(incoming, response).catch(() => abortUpstream(incoming, response));
	});
	readonly createReceipts: NativeCreateReceipts;
	constructor(
		private upstream: string,
		private options: { fixtureKeys?: FixtureKeys; persistReceipts?: (entries: readonly CreateReceipt[]) => Promise<void> } = {},
	) {
		if (options.fixtureKeys && new URL(upstream).hostname !== '127.0.0.1') throw new Error('fixture_keys_require_loopback');
		this.createReceipts = new NativeCreateReceipts(options.persistReceipts);
	}
	private append(event: SemanticProxy['events'][number]): void {
		this.events.push(event);

		if (this.events.length > 128) this.events.splice(0, this.events.length - 128);
	}
	async listen(port: number): Promise<void> {
		await new Promise<void>((resolve, reject) => {
			this.server.once('error', reject);

			this.server.listen(port, '127.0.0.1', () => {
				this.server.off('error', reject);
				resolve();
			});
		});

		const address = this.server.address();

		if (!address || typeof address === 'string') throw new Error('proxy_bind_failed');
		this.origin = `http://127.0.0.1:${address.port}`;
	}
	arm(fault: Fault): void {
		if (this.fault) throw new Error('fault_already_armed');
		if (fault.path && !this.counters.watchedPaths[fault.path]) {
			const paths = Object.keys(this.counters.watchedPaths);

			if (paths.length >= 128) delete this.counters.watchedPaths[paths[0]];
			this.counters.watchedPaths[fault.path] = {};
		}

		const kinds = [
			'barrier',
			'response-barrier',
			'response-body-barrier',
			'buffered-late',
			'embedded-error',
			'delay',
			'status',
			'reset',
			'reset-body',
			'ignored-condition',
			'stale-list',
			'corrupt-response',
			'lost-response-after-commit',
			'response-override',
		];

		if (
			!kinds.includes(fault.kind) ||
			!validResponseOverride(fault) ||
			(fault.ignoreDestinationCondition !== undefined &&
				(typeof fault.ignoreDestinationCondition !== 'boolean' ||
					(fault.ignoreDestinationCondition &&
						(fault.kind !== 'buffered-late' || !this.options.fixtureKeys || !['PUT', 'POST'].includes(fault.method ?? ''))))) ||
			(fault.kind === 'status' && ![403, 404, 429, 500, 502, 503].includes(fault.status ?? 0)) ||
			(fault.errorCode !== undefined &&
				(!['InternalError', 'SlowDown'].includes(fault.errorCode) ||
					!['embedded-error', 'status'].includes(fault.kind) ||
					(fault.kind === 'status' && ![429, 500, 502, 503].includes(fault.status ?? 0)))) ||
			(fault.retryAfter !== undefined && (typeof fault.retryAfter !== 'string' || fault.retryAfter.length > 80 || /[\r\n]/.test(fault.retryAfter))) ||
			(['reset-body', 'response-body-barrier'].includes(fault.kind) &&
				(!Number.isInteger(fault.afterBytes) || (fault.afterBytes ?? 0) < 1 || (fault.afterBytes ?? 0) > 32 * 1048576)) ||
			(fault.queryKey !== undefined && !/^[A-Za-z][A-Za-z0-9-]{0,63}$/.test(fault.queryKey)) ||
			(fault.queryValue !== undefined &&
				(!fault.queryKey || typeof fault.queryValue !== 'string' || fault.queryValue.length > 1024 || /[\r\n]/.test(fault.queryValue))) ||
			(fault.copyCondition !== undefined && (fault.copyCondition.length > 256 || /[\r\n]/.test(fault.copyCondition))) ||
			(fault.range !== undefined && fault.range !== 'absent' && !/^bytes=[0-9]+-[0-9]*$/.test(fault.range)) ||
			(fault.kind === 'delay' && (!Number.isInteger(fault.delayMs) || (fault.delayMs ?? -1) < 0 || (fault.delayMs ?? 0) > 10000))
		)
			throw new Error('fault_invalid');

		if (
			['barrier', 'response-barrier', 'response-body-barrier', 'buffered-late'].includes(fault.kind) ||
			(fault.kind === 'status' && fault.barrier !== undefined)
		) {
			if (!fault.barrier || this.barriers.has(fault.barrier)) throw new Error('barrier_invalid');

			let release!: () => void;

			const wait = new Promise<void>((resolve) => {
				release = resolve;
			});

			this.barriers.set(fault.barrier, { reached: false, resolve: release, wait });
		}

		this.fault = { ...fault };
	}
	async waitReached(name: string): Promise<void> {
		const started = Date.now();

		while (!this.barriers.get(name)?.reached) {
			if (Date.now() - started > 5000) throw new Error('barrier_timeout');
			await Bun.sleep(5);
		}
	}
	release(name: string): void {
		const barrier = this.barriers.get(name);

		if (!barrier?.reached) throw new Error('barrier_not_reached');
		barrier.resolve();
	}
	clear(): void {
		this.fault = undefined;
		this.counters.watchedPaths = {};

		for (const barrier of this.barriers.values()) barrier.resolve();
		this.barriers.clear();
		this.append({ event: 'faults_cleared' });
	}
	async close(): Promise<void> {
		for (const barrier of this.barriers.values()) barrier.resolve();
		this.server.closeAllConnections();
		await new Promise<void>((resolve) => this.server.close(() => resolve()));
	}
	private async forward(incoming: IncomingMessage, response: ServerResponse): Promise<void> {
		this.counters.requests++;

		const method = incoming.method as keyof typeof this.counters.methods;
		this.counters.methods[Object.hasOwn(this.counters.methods, method) ? method : 'OTHER']++;

		const watched = this.counters.watchedPaths[incoming.url?.split('?')[0] ?? ''];

		if (watched) {
			const method = incoming.method ?? 'UNKNOWN';
			watched[method] = (watched[method] ?? 0) + 1;
		}

		const callId = typeof incoming.headers['x-hydra-lab-call'] === 'string' ? incoming.headers['x-hydra-lab-call'] : undefined;
		const audit =
			callId && /^[0-9a-f-]{36}$/.test(callId)
				? {
						callId,
						frontendRequestId : String(incoming.headers['x-hydra-lab-front-request'] ?? ''),
						path              : incoming.url?.split('?')[0],
						method            : incoming.method,
					}
				: undefined;

		if (audit) this.append({ event: 'request_received', ...audit });

		const fault =
			this.fault &&
			(!this.fault.method || incoming.method === this.fault.method) &&
			(!this.fault.path || incoming.url?.split('?')[0] === this.fault.path) &&
			(!this.fault.queryKey || new URL(incoming.url ?? '/', 'http://fixture').searchParams.has(this.fault.queryKey)) &&
			(this.fault.queryValue === undefined ||
				new URL(incoming.url ?? '/', 'http://fixture').searchParams.get(this.fault.queryKey!) === this.fault.queryValue) &&
			(this.fault.copyCondition === undefined || incoming.headers['x-amz-copy-source-if-match'] === this.fault.copyCondition) &&
			(this.fault.range === undefined ||
				(this.fault.range === 'absent' ? incoming.headers.range === undefined : incoming.headers.range === this.fault.range))
				? this.fault
				: undefined;

		if (fault) {
			this.fault = undefined;

			this.append({ event: 'fault_reached', kind: fault.kind });
		}

		let detachedBody: Buffer | undefined;

		if (fault?.kind === 'buffered-late') {
			const chunks: Buffer[] = [];

			let size = 0;

			for await (const value of incoming) {
				const chunk = Buffer.from(value);
				size += chunk.length;

				if (size > 1048576) throw new Error('late_body_limit');
				chunks.push(chunk);
			}

			detachedBody = Buffer.concat(chunks);
			this.counters.requestWireBodyBytes += size;

			this.append({ event: 'late_request_buffered', barrier: fault.barrier, ...audit });
			await this.enterBarrier(fault.barrier!, 30000);
		}

		if (fault?.kind === 'reset') {
			abortUpstream(incoming, response);

			return;
		}

		if (fault?.kind === 'embedded-error') {
			const code = fault.errorCode ?? 'InternalError';

			this.append({ event: 'controlled_xml_error', status: 200, code });

			response.writeHead(200, {
				'content-type': 'application/xml',
				...(fault.retryAfter === undefined ? {} : { 'retry-after': fault.retryAfter }),
			});

			response.end(`<Error><Code>${code}</Code><Message>Controlled fixture error</Message></Error>`);

			return;
		}

		if (fault?.kind === 'status') {
			if (fault.barrier) await this.enterBarrier(fault.barrier, 30000);

			const code =
				fault.errorCode ??
				(fault.status === 403 ? 'AccessDenied' : fault.status === 404 ? 'NoSuchKey' : fault.status === 429 ? 'SlowDown' : 'InternalError');

			this.append({ event: 'controlled_xml_error', status: fault.status, code });

			response.writeHead(fault.status!, {
				'content-type': 'application/xml',
				...(fault.retryAfter === undefined ? {} : { 'retry-after': fault.retryAfter }),
			});

			response.end(`<Error><Code>${code}</Code></Error>`);

			return;
		}

		if (fault?.kind === 'delay') await Bun.sleep(fault.delayMs!);
		if (fault?.kind === 'barrier') {
			await this.enterBarrier(fault.barrier!);
		}

		if (fault?.kind === 'stale-list') {
			if (!incoming.url?.includes('list-type=') || !this.cachedList) throw new Error('stale_list_cache_unavailable');
			response.writeHead(this.cachedList.status, this.cachedList.headers);
			response.end(this.cachedList.body);

			return;
		}

		if (
			await this.policyFixture.handle(
				incoming,
				response,
				async () => {
					if (fault?.kind === 'response-barrier') await this.enterBarrier(fault.barrier!);
				},
				fault?.kind === 'lost-response-after-commit',
			)
		) {
			this.counters.controlledPolicyResponses++;

			return;
		}

		let headers = { ...incoming.headers };

		if (fault?.ignoreDestinationCondition && detachedBody !== undefined) {
			headers = withoutDestinationCondition(incoming.method ?? '', incoming.url ?? '/', headers, detachedBody, this.options.fixtureKeys!);

			this.append({ event: 'condition_ignored_with_valid_resign', barrier: fault.barrier, ...audit });
		}

		if (fault?.kind === 'ignored-condition')
			for (const key of Object.keys(headers)) if (key.startsWith('if-') || key.startsWith('x-amz-copy-source-if-')) delete headers[key];

		const modeled = this.metadataFixture.response(incoming.method, incoming.url ?? '/');

		if (modeled !== undefined) {
			this.counters.controlledMetadataResponses++;
			response.writeHead(200, { 'content-type': 'application/xml', 'content-length': Buffer.byteLength(modeled) }).end(modeled);

			return;
		}

		const target = new URL(this.upstream);
		const rawPath = incoming.url ?? '/';

		if (!rawPath.startsWith('/')) {
			abortUpstream(incoming, response);

			return;
		}

		const query = new URLSearchParams(rawPath.split('?')[1] ?? '');
		const outgoing = request(target, {
			method : incoming.method,
			path   : rawPath,
			headers,
			timeout: 15000,
		});

		if (audit) this.append({ event: 'backend_request_forwarded', ...audit });
		this.counters.forwardedRequests++;

		const operation =
			incoming.method === 'POST' && query.has('uploads')
				? 'create'
				: incoming.method === 'PUT' && query.has('partNumber')
					? 'part'
					: incoming.method === 'POST' && query.has('uploadId')
						? 'complete'
						: incoming.method === 'GET' && query.has('uploadId')
							? 'listParts'
							: incoming.method === 'DELETE' && query.has('uploadId')
								? 'abort'
								: incoming.method === 'HEAD'
									? 'head'
									: incoming.method === 'GET' && (query.has('list-type') || query.has('versions'))
										? 'list'
										: incoming.method === 'GET'
											? 'get'
											: incoming.method === 'PUT'
												? 'put'
												: incoming.method === 'DELETE'
													? 'delete'
													: 'other';

		this.counters.operations[operation]++;

		let backendEnded = false;

		outgoing.on('timeout', () => {
			if (!backendEnded) outgoing.destroy(new Error('upstream_timeout'));
		});

		outgoing.on('error', () => {
			if (!backendEnded) abortUpstream(incoming, response);
		});

		incoming.on('aborted', () => {
			if (!backendEnded && detachedBody === undefined) outgoing.destroy();
		});

		response.on('close', () => {
			if (!response.writableFinished && detachedBody === undefined) outgoing.destroy();
		});

		outgoing.on('response', (backend) => {
			const receipt = this.createReceipts.capture(incoming, backend);

			receipt.catch(() => this.append({ event: 'fixture_create_receipt_persist_failed' }));

			backend.on('data', (chunk: Buffer) => {
				this.counters.responseBodyBytes += chunk.length;
			});

			backend.on('end', () => {
				backendEnded = true;
				this.counters.completedResponses++;

				if (detachedBody !== undefined) this.append({ event: 'late_backend_completed', barrier: fault?.barrier, ...audit, status: backend.statusCode });
			});

			if (detachedBody !== undefined && response.destroyed) {
				backend.resume();

				return;
			}

			backend.on('error', () => {
				if (!backendEnded) abortUpstream(incoming, response);
			});

			if (fault?.kind === 'response-barrier') {
				const chunks: Buffer[] = [];

				let size = 0;

				backend.on('data', (chunk: Buffer) => {
					size += chunk.length;

					if (size > 1048576) {
						outgoing.destroy();
						abortUpstream(incoming, response);
					} else chunks.push(chunk);
				});

				backend.on('end', () => {
					if (size > 1048576) return;
					this.append({ event: 'backend_completed_response_barrier', ...audit });

					this.enterBarrier(fault.barrier!).then(
						() => {
							response.writeHead(backend.statusCode ?? 502, backend.headers);
							response.end(Buffer.concat(chunks));
						},
						() => abortUpstream(incoming, response),
					);
				});

				return;
			}

			// Pinned S3Mock 5.2.3 emits Version entries under ListBucketResult.
			// Fixture-only XML root adaptation, never native provider compatibility.
			if (query.has('versions') && backend.statusCode === 200) {
				const chunks: Buffer[] = [];

				let bytes = 0;

				backend.on('data', (chunk: Buffer) => {
					bytes += chunk.length;

					if (bytes > 1048576) {
						outgoing.destroy();
						abortUpstream(incoming, response);
					} else chunks.push(chunk);
				});

				backend.on('end', () => {
					const xml = Buffer.concat(chunks).toString('utf8');

					if (xml.includes('<ListVersionsResult')) {
						response.writeHead(200, backend.headers);
						response.end(xml);

						return;
					}

					if (!xml.includes('<ListBucketResult')) {
						abortUpstream(incoming, response);

						return;
					}

					const fixed = xml.replace('<ListBucketResult', '<ListVersionsResult').replace('</ListBucketResult>', '</ListVersionsResult>');
					const headers = { ...backend.headers };
					delete headers['content-length'];
					this.append({ event: 'fixture_versions_xml_root_adapted' });
					response.writeHead(200, headers);
					response.end(fixed);
				});

				return;
			}

			if (audit) backend.on('end', () => this.append({ event: 'backend_response_completed', ...audit, status: backend.statusCode }));
			if (fault?.kind === 'lost-response-after-commit' && (backend.statusCode ?? 0) >= 200 && (backend.statusCode ?? 0) < 300) {
				backend.resume();

				backend.on('end', () => {
					receipt.then(
						() => {
							this.append({ event: 'backend_committed_reply_lost', ...audit });
							abortUpstream(incoming, response);
						},
						() => abortUpstream(incoming, response),
					);
				});

				return;
			}

			const replyHeaders = fault?.kind === 'response-override' ? { ...backend.headers, ...fault.responseHeaders } : { ...backend.headers };

			if (fault?.kind === 'reset-body') replyHeaders.connection = 'close';

			response.writeHead(
				fault?.kind === 'response-override' ? (fault.responseStatus ?? backend.statusCode ?? 502) : (backend.statusCode ?? 502),
				replyHeaders,
			);

			if (fault?.kind === 'response-body-barrier') {
				let left = fault.afterBytes!;

				const body = new Transform({
					transform: (chunk: Buffer, _encoding, done) => {
						if (left === 0) {
							done(null, chunk);

							return;
						}

						const prefix = Math.min(left, chunk.length);
						left -= prefix;

						body.push(chunk.subarray(0, prefix));

						if (left === 0)
							this.enterBarrier(fault.barrier!).then(
								() => done(null, chunk.subarray(prefix)),
								(error) => done(error),
							);
						else done();
					},
				});

				body.on('error', () => {
					outgoing.destroy();
					abortUpstream(incoming, response);
				});

				backend.pipe(body).pipe(response);

				return;
			}

			if (fault?.kind === 'reset-body') {
				let remaining = fault.afterBytes!;

				backend.on('data', (chunk: Buffer) => {
					if (remaining <= 0) return;

					const take = Math.min(remaining, chunk.length);
					remaining -= take;

					const ended = remaining === 0;

					if (ended) backend.pause();

					response.write(chunk.subarray(0, take), () => {
						if (ended) {
							this.append({ event: 'response_body_reset' });
							// Сохраняем исходный Content-Length: FIN гарантирует
							// префикс, но оставляет HTTP-тело неполным.
							response.end();
							outgoing.destroy();
						}
					});
				});

				backend.on('end', () => {
					if (remaining > 0) response.end();
				});

				return;
			}

			if (incoming.url?.includes('list-type=')) {
				const chunks: Buffer[] = [];

				let size = 0;

				backend.on('data', (chunk: Buffer) => {
					size += chunk.length;

					if (size <= 1048576) chunks.push(Buffer.from(chunk));
				});

				backend.on('end', () => {
					this.cachedList =
						size <= 1048576 ? { body: Buffer.concat(chunks), status: backend.statusCode ?? 502, headers: backend.headers } : undefined;
				});
			}

			if (fault?.kind === 'corrupt-response') {
				let changed = false;

				backend
					.pipe(
						new Transform({
							transform(chunk: Buffer, _encoding, done) {
								if (!changed && chunk.length) {
									chunk = Buffer.from(chunk);
									chunk[0] ^= 1;
									changed = true;
								}

								done(null, chunk);
							},
						}),
					)
					.pipe(response);
			} else backend.pipe(response);
		});

		incoming.on('data', (chunk: Buffer) => {
			this.counters.requestWireBodyBytes += chunk.length;
		});

		if (detachedBody !== undefined) outgoing.end(detachedBody);
		else incoming.pipe(outgoing);
	}
	private async enterBarrier(name: string, timeoutMs = 10000): Promise<void> {
		const barrier = this.barriers.get(name);

		if (!barrier) throw new Error('barrier_missing');
		barrier.reached = true;

		let timer: ReturnType<typeof setTimeout> | undefined;

		try {
			await Promise.race([
				barrier.wait,
				new Promise<never>((_, reject) => {
					timer = setTimeout(() => reject(new Error('barrier_timeout')), timeoutMs);
				}),
			]);
		} finally {
			clearTimeout(timer);
		}
	}
}
