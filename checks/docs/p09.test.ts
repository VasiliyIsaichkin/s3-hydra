import { expect, test } from 'bun:test';

type Contract = {
	components : { schemas: Record<string, { properties: Record<string, { type?: string | string[] }> }> };
	paths      : Record<string, Record<string, { 'x-roles': string[]; responses: Record<string, unknown> }>>;
};

const doc = Bun.YAML.parse(await Bun.file('docs/contracts/management.openapi.yaml').text()) as Contract;

test('P09 binding contract represents automatic fallback and scheduled observation', () => {
	const binding = doc.components.schemas.SourceBinding.properties;

	expect(binding.readPriority.type).toEqual(['integer', 'null']);
	expect(binding.scanInterval).toBeDefined();
	expect(binding.observer).toBeDefined();
	expect(doc.paths['/buckets/{id}/sources/{sourceId}'].get['x-roles']).toEqual(['full_access', 'read_only']);
	expect(doc.paths['/buckets/{id}/sources/{sourceId}'].patch.responses['200']).toBeDefined();
	expect(doc.paths['/buckets/{id}/sources/{sourceId}/reconcile'].post.responses['202']).toBeDefined();
});
