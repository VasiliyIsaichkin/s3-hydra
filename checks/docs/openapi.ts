import assert from 'node:assert/strict';

type ObjectNode = Record<string, unknown>;

function object(value: unknown): ObjectNode {
	assert(value !== null && typeof value === 'object' && !Array.isArray(value), 'Expected object');

	return value as ObjectNode;
}

function walk(value: unknown, visit: (node: ObjectNode) => void): void {
	if (Array.isArray(value)) {
		value.forEach((item) => walk(item, visit));

		return;
	}

	if (value !== null && typeof value === 'object') {
		visit(object(value));
		Object.values(value).forEach((item) => walk(item, visit));
	}
}

function resolve(document: ObjectNode, ref: unknown): ObjectNode {
	assert(typeof ref === 'string' && ref.startsWith('#/'), `Non-local reference: ${ref}`);

	let value: unknown = document;

	for (const part of ref.slice(2).split('/')) value = object(value)[part.replace(/~1/g, '/').replace(/~0/g, '~')];
	return object(value);
}

export function validateOpenApi(value: unknown) {
	const document = object(value);

	assert(document.openapi === '3.1.0', 'Expected OpenAPI 3.1.0');

	const paths = object(document.paths);
	const schemas = object(object(document.components).schemas);
	const operationIds = new Set<string>();

	let refs = 0,
		mutations = 0,
		readOnlyGets = 0,
		closedObjects = 0,
		bodyOperations = 0;

	walk(document, (node) => {
		if (node.$ref !== undefined) {
			resolve(document, node.$ref);
			refs++;
		}

		if (node.type === 'object' && node.additionalProperties === false) closedObjects++;
	});

	for (const [path, pathValue] of Object.entries(paths)) {
		const item = object(pathValue);

		for (const [method, raw] of Object.entries(item)) {
			if (!['get', 'post', 'put', 'patch', 'delete'].includes(method)) continue;

			const op = object(raw);

			assert(typeof op.operationId === 'string' && !operationIds.has(op.operationId), `Invalid/duplicate operation ${path}`);
			operationIds.add(op.operationId);
			assert(Array.isArray(op['x-roles']), `Missing roles: ${path}`);

			const roles = op['x-roles'];
			const responses = object(op.responses);
			const parameters = [...(Array.isArray(item.parameters) ? item.parameters : []), ...(Array.isArray(op.parameters) ? op.parameters : [])].map((p) => {
				const node = object(p);

				return node.$ref ? resolve(document, node.$ref) : node;
			});

			for (const [, name] of path.matchAll(/\{([^}]+)\}/g)) {
				assert(
					parameters.some((p) => p.in === 'path' && p.name === name && p.required === true),
					`Missing path parameter ${path}:${name}`,
				);
			}

			if (op.requestBody) {
				assert(responses['413'], `Missing body limit response: ${path}`);
				bodyOperations++;
			}

			if (method !== 'get') {
				mutations++;
				assert(!roles.includes('read_only') || op.operationId === 'logout', `Read-only mutation ${path}`);

				if (op.operationId !== 'login')
					assert(
						parameters.some((p) => p.name === 'X-CSRF-Token' && p.required === true),
						`Missing CSRF: ${path}`,
					);

				if (!['login', 'logout'].includes(op.operationId)) {
					assert(
						parameters.some((p) => p.name === 'Idempotency-Key' && p.required === true),
						`Missing idempotency: ${path}`,
					);
				}

				if (
					['patch', 'put', 'delete'].includes(method) ||
					/\/(primary|rejoin|reveal|password|diagnostics)$/.test(path) ||
					/^\/buckets\/\{id\}\/sources$/.test(path)
				) {
					assert(
						parameters.some((p) => p.name === 'If-Match' && p.required === true),
						`Missing CAS: ${path}`,
					);

					assert(responses['412'] && responses['428'], `Missing CAS responses: ${path}`);
				}
			} else if (roles.includes('read_only')) {
				readOnlyGets++;
				assert(!/^\/(keys|credentials|principals|users|audit)(\/|$)/.test(path), `Private read-only route ${path}`);
			}
		}
	}

	const forbidden = new Set(['secretKey', 'accessKeyId', 'password', 'passwordHash', 'csrfToken', 'sessionToken', 'ciphertext', 'credentialId']);

	for (const root of ['Snapshot', 'OverviewAttention', 'Source', 'Operation', 'EventEnvelope', 'ReadOnlyEventEnvelope']) {
		const visited = new Set<string>();
		const inspect = (node: ObjectNode) => {
			for (const property of Object.keys(node.properties ? object(node.properties) : {}))
				assert(!forbidden.has(property), `Sensitive property ${root}:${property}`);

			if (typeof node.$ref === 'string' && !visited.has(node.$ref)) {
				visited.add(node.$ref);
				walk(resolve(document, node.$ref), inspect);
			}
		};

		assert(schemas[root], `Missing schema ${root}`);
		walk(schemas[root], inspect);
	}

	return {
		paths      : Object.keys(paths).length,
		operations : operationIds.size,
		mutations,
		readOnlyGets,
		schemas: Object.keys(schemas).length,
		closedObjects,
		refs,
		bodyOperations,
		validation: 'local references, roles, CAS/CSRF/idempotency and safe DTO reachability; not a full OpenAPI validator',
	};
}
