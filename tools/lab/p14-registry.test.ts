import { expect, test } from 'bun:test';

import { parseArgs } from './args';
import { p14Registry, p14Result, requiredP14 } from './p14-results';
import { managementUpstream, parseSseFrame } from './p14-stream';

test('P14 resolves Caddy TCP upstreams to the loopback address in the manifest', () => {
	expect(managementUpstream(new Headers({ 'x-hydra-lab-upstream': 'tcp/127.0.0.1:17001' }))).toBe('127.0.0.1:17001');
	expect(managementUpstream(new Headers({ 'x-hydra-lab-upstream': '127.0.0.1:17001' }))).toBe('127.0.0.1:17001');
	expect(managementUpstream(new Headers({ 'x-hydra-lab-upstream': 'remote.invalid:17001' }))).toBe('');
});

test('P14 requires a fresh owned geo acceptance lifecycle', () => {
	expect(parseArgs(['test', '--stage', 'P14', '--profile', 'geo', '--suite', 'acceptance', '--seed', '1414'])).toMatchObject({
		stage   : 'P14',
		profile : 'geo',
		suite   : 'acceptance',
		seed    : 1414,
	});

	for (const args of [
		['test', '--stage', 'P14', '--profile', 'site', '--suite', 'acceptance'],
		['test', '--stage', 'P14', '--profile', 'geo', '--suite', 'acceptance', '--run-id', crypto.randomUUID()],
		['test', '--stage', 'P14', '--profile', 'geo', '--suite', 'acceptance', '--fixture', 's3mock'],
		['test', '--stage', 'P14', '--profile', 'geo'],
	])
		expect(() => parseArgs(args)).toThrow('acceptance_scope_invalid');
});

test('P14 guard requires every exact case and preserves tests-only state', async () => {
	const { registry, operations, required } = await p14Registry();
	const evidence = required.map((id) => ({ id, pass: true }));

	expect(p14Result(required, registry.guards, evidence).status).toBe('phase_gate_passed');

	for (const id of required) {
		const omitted = evidence.filter((row) => row.id !== id);
		const expected = registry.guards.includes(id) ? 'tests_passed' : 'FAIL';

		expect(p14Result(required, registry.guards, omitted).status).toBe(expected);

		expect(
			p14Result(
				required,
				registry.guards,
				evidence.map((row) => ({ ...row, pass: row.id !== id })),
			).status,
		).toBe(expected);
	}

	expect(() => p14Result(required, registry.guards, [...evidence, evidence[0]!])).toThrow('P14_duplicate_evidence');
	expect(() => p14Result(required, registry.guards, [...evidence, { id: 'unexpected', pass: true }])).toThrow('P14_unregistered_evidence');
	expect(() => requiredP14(registry, operations.slice(1))).toThrow('P14_registry_shape_invalid');
});

test('P14 operation role and response registry follows canonical OpenAPI', async () => {
	type Parameter = { $ref?: string; in?: string; name?: string; required?: boolean };
	type Operation = { operationId: string; 'x-roles': string[]; parameters?: Parameter[]; responses: Record<string, unknown> };

	const specification = Bun.YAML.parse(await Bun.file('docs/contracts/management.openapi.yaml').text()) as {
		paths      : Record<string, Partial<Record<'get' | 'post' | 'patch' | 'delete', Operation>> & { parameters?: Parameter[] }>;
		components : { parameters: Record<string, Parameter> };
	};
	const canonical = Object.entries(specification.paths)
		.flatMap(([path, item]) =>
			(['get', 'post', 'patch', 'delete'] as const).flatMap((method) => {
				const operation = item[method];

				if (!operation) return [];

				const requiredHeaders = [...(item.parameters ?? []), ...(operation.parameters ?? [])]
					.map((p) => (p.$ref ? specification.components.parameters[p.$ref.split('/').at(-1)!] : p))
					.filter((p) => p?.required && p.in === 'header')
					.map((p) => p!.name!.toLowerCase())
					.sort();

				return [
					{
						path        : '/api/v1' + path,
						method      : method.toUpperCase(),
						operationId : operation.operationId,
						roles       : operation['x-roles'].slice().sort(),
						requiredHeaders,
						responses: Object.keys(operation.responses).sort(),
					},
				];
			}),
		)
		.sort((a, b) => a.operationId.localeCompare(b.operationId));
	const { operations } = await p14Registry();
	const observed = operations
		.map((op) => ({ ...op, roles: op.roles.slice().sort(), requiredHeaders: op.requiredHeaders.slice().sort(), responses: op.responses.slice().sort() }))
		.sort((a, b) => a.operationId.localeCompare(b.operationId));

	expect<unknown>(observed).toEqual(canonical);
});

test('P14 SSE probes discriminate comments, missing frames and conflicting event IDs', () => {
	const data = {
		eventId       : 'opaque-fixture-cursor',
		schemaVersion : 1,
		kind          : 'invalidation',
		resourceType  : 'bucket',
		data          : { resource: { resourceType: 'bucket' }, reason: 'batch' },
	} as const;
	const frame = (id: string, kind: string) => `id: ${id}\r\nevent: ${kind}\r\ndata: ${JSON.stringify(data)}`;

	expect(parseSseFrame(': ping')).toEqual({ heartbeat: true });
	expect(parseSseFrame(frame(data.eventId, data.kind))).toEqual({ event: data });
	expect(() => parseSseFrame(frame('wrong-cursor', data.kind))).toThrow('sse_id_kind_schema');
	expect(() => parseSseFrame(frame(data.eventId, 'progress'))).toThrow('sse_id_kind_schema');
	expect(() => parseSseFrame('data: {"kind":"status"}')).toThrow('unique_sse_frame_field');
});
