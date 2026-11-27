import { expect, test } from 'bun:test';

import { validateOpenApi } from './openapi.ts';

const source = await Bun.file(new URL('../../docs/contracts/management.openapi.yaml', import.meta.url)).text();
type Fixture = {
	components : { schemas: Record<string, { properties: Record<string, unknown> }> };
	paths      : Record<string, Record<string, { 'x-roles': string[]; parameters: unknown[] }>>;
};

function fixture(): Fixture {
	return Bun.YAML.parse(source) as Fixture;
}

test('resolve the actual management contract', () => {
	expect(validateOpenApi(fixture()).operations).toBe(76);
});

test('bucket creation accepts only the initial policy settings', () => {
	const { schemas } = fixture().components;
	const createPolicy = schemas.BucketCreate.properties.policy as { $ref: string };
	const schema = schemas[createPolicy.$ref.split('/').at(-1)!]!;

	expect(Object.keys(schema.properties).sort()).toEqual(['conflictMode', 'importExistingVersions', 'partitionBackground', 'versioningMode']);
	expect(schemas.BucketPolicyPatch.properties.nativeSettings).toBeDefined();
	expect(schemas.BucketPolicyPatch.properties.nativeAuditInterval).toBeDefined();
});

test('reject a broken local reference', () => {
	const doc = fixture();
	doc.components.schemas.Source.properties.broken = { $ref: '#/components/schemas/Missing' };

	expect(() => validateOpenApi(doc)).toThrow();
});

test('reject a secret reachable through the public snapshot', () => {
	const doc = fixture();
	doc.components.schemas.Source.properties.secretKey = { type: 'string' };

	expect(() => validateOpenApi(doc)).toThrow('Sensitive property');
});

test('reject a secret reachable through the attention item', () => {
	const doc = fixture();
	doc.components.schemas.OverviewAttentionItem.properties.secretKey = { type: 'string' };

	expect(() => validateOpenApi(doc)).toThrow('Sensitive property');
});

test('reject a private read-only route', () => {
	const doc = fixture();

	doc.paths['/keys'].get['x-roles'].push('read_only');
	expect(() => validateOpenApi(doc)).toThrow('Private read-only');
});

test('reject missing CSRF on mutation', () => {
	const doc = fixture();
	doc.paths['/keys/{id}'].patch.parameters = [];

	expect(() => validateOpenApi(doc)).toThrow('Missing CSRF');
});
