import { join } from 'node:path';

import { root } from './model';
import type { CaseResult } from './acceptance-gate';

type Role = 'anonymous' | 'full_access' | 'read_only';

export type OperationContract = {
	operationId     : string;
	method          : 'GET' | 'POST' | 'PATCH' | 'DELETE';
	path            : string;
	roles           : Role[];
	requiredHeaders : string[];
	responses       : string[];
};

export type Target = { target: string; profile: 'geo' | 'site'; required: string[] };

export type Registry = {
	schemaVersion : number;
	targets       : Target[];
	http          : string[];
	guards        : string[];
};

const targets = [
	['s14_management', 'geo'],
	['s14_sse', 'geo'],
	['s12_autonomy', 'geo'],
	['s13_recovery', 'geo'],
	['s03_security', 'site'],
	['s09_observation', 'site'],
	['s10_multiinstance', 'site'],
] as const;

export const rustId = (target: string, name: string) => `RUST:${target}:${name}`;
export const roleId = (operation: OperationContract) => `HTTP:ROLE:${operation.operationId}`;

function uniqueValues(values: string[]) {
	return values.length !== 0 && new Set(values).size === values.length;
}

export function requiredP14(registry: Registry, operations: OperationContract[]) {
	if (registry.schemaVersion !== 1 || registry.targets.length !== targets.length || operations.length !== 75) throw new Error('P14_registry_shape_invalid');
	for (const [target, profile] of targets) {
		const row = registry.targets.find((item) => item.target === target);

		if (row?.profile !== profile || !uniqueValues(row.required) || row.required.some((name) => !/^[A-Za-z0-9_]+(?:::[A-Za-z0-9_]+)*$/.test(name)))
			throw new Error('P14_target_registry_incomplete:' + target);
	}

	const paths = new Set(operations.map((op) => op.path));
	const routeKeys = operations.map((op) => `${op.method} ${op.path}`);

	if (
		paths.size !== 49 ||
		!uniqueValues(routeKeys) ||
		operations.some(
			(op) =>
				!op.path.startsWith('/api/v1/') ||
				!['GET', 'POST', 'PATCH', 'DELETE'].includes(op.method) ||
				!uniqueValues(op.roles) ||
				op.roles.some((role) => !['anonymous', 'read_only', 'full_access'].includes(role)) ||
				!op.responses.some((value) => /^20[0124]$/.test(value)) ||
				!Array.isArray(op.requiredHeaders),
		)
	)
		throw new Error('P14_operation_registry_incomplete');

	const ids = [
		...registry.targets.flatMap((row) => row.required.map((name) => rustId(row.target, name))),
		...operations.map(roleId),
		...registry.http,
		...registry.guards,
	];

	if (!uniqueValues(ids) || !uniqueValues(registry.http) || !uniqueValues(registry.guards)) throw new Error('P14_registry_duplicate_or_empty_case');

	return ids;
}

export async function p14Registry() {
	const registry = (await Bun.file(join(root, 'docs/contracts/P14-runtime-cases.json')).json()) as Registry;
	const contract = (await Bun.file(join(root, 'docs/contracts/P14-acceptance-cases.json')).json()) as {
		schemaVersion : number;
		operations    : OperationContract[];
	};

	if (contract.schemaVersion !== 1) throw new Error('P14_operation_registry_version');

	return { registry, operations: contract.operations, required: requiredP14(registry, contract.operations) };
}

export function p14Result(required: string[], guards: string[], evidence: CaseResult[]) {
	const actual = new Map<string, CaseResult>();
	const allowed = new Set(required);

	for (const row of evidence) {
		if (!allowed.has(row.id)) throw new Error('P14_unregistered_evidence:' + row.id);
		if (actual.has(row.id)) throw new Error('P14_duplicate_evidence:' + row.id);
		actual.set(row.id, row);
	}

	const cases = required.map((id) => actual.get(id) ?? { id, pass: false, details: 'MISSING' });
	const testsPassed = cases.filter((row) => !guards.includes(row.id)).every((row) => row.pass);
	const phaseGatePassed = cases.length > 0 && cases.every((row) => row.pass);

	return { status: phaseGatePassed ? 'phase_gate_passed' : testsPassed ? 'tests_passed' : 'FAIL', testsPassed, phaseGatePassed, cases };
}
