import { expect, test } from 'bun:test';

import { MetadataFixture, metadataKey, metadataEtag } from './metadata-fixture';

test('metadata model is explicit, page bounded and bucket bound even with30million entries', () => {
	const f = new MetadataFixture();

	expect(f.response('GET', '/owned-bucket?list-type=2')).toBeUndefined();
	f.configure({ bucket: 'owned-bucket', count: 30000000 });
	expect(metadataKey(0)).toBe('photo-00000000');
	expect(metadataKey(29999999)).toBe('photo-29999999');
	expect(metadataEtag(0)).toBe('"cfcd208495d565ef66e7dff9f98764da"');

	const first = f.response('GET', '/owned-bucket?list-type=2&max-keys=1000')!;

	expect(first.match(/<Contents>/g)?.length).toBe(1000);
	expect(first.length).toBeLessThan(300000);

	const cursor = /<NextContinuationToken>([^<]+)</.exec(first)![1];

	expect(f.response('GET', `/owned-bucket?list-type=2&continuation-token=${cursor}`)).toContain('<Key>photo-00001000</Key>');
	expect(f.response('GET', '/other-bucket?list-type=2')).toBeUndefined();
	expect(f.response('GET', '/owned-bucket/key')).toBeUndefined();
	expect(f.response('GET', '/owned-bucket?list-type=2&prefix=diagnostic')).toContain('<KeyCount>0</KeyCount>');
	expect(() => f.response('GET', '/owned-bucket?list-type=2&max-keys=1001')).toThrow();
	f.configure(null);
	expect(f.response('GET', '/owned-bucket?list-type=2')).toBeUndefined();
});
