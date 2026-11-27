import { expect, test } from 'bun:test';

import { ingressBarrier, waitDataIngress } from './ingress-ready';
import { createManifest } from './model';

test('ingress readiness requires a real S3 auth response from every exact owned upstream', () => {
	const observe = ingressBarrier(['127.0.0.1:21001', '127.0.0.1:21002']);
	const denied = '<Error><Code>AccessDenied</Code></Error>';

	expect(observe(503, '<Error><Code>ServiceUnavailable</Code></Error>', '127.0.0.1:21001')).toBe(false);
	expect(observe(200, denied, '127.0.0.1:21001')).toBe(false);
	expect(observe(403, '<html>Denied</html>', '127.0.0.1:21001')).toBe(false);
	expect(observe(403, denied, '127.0.0.1:21003')).toBe(false);
	expect(observe(403, denied, null)).toBe(false);
	expect(observe(403, denied, '127.0.0.1:21001')).toBe(false);
	expect(observe(403, denied, '127.0.0.1:21001')).toBe(false);
	expect(observe(403, denied, 'udp/127.0.0.1:21002')).toBe(false);
	expect(observe(403, denied, 'tcp/127.0.0.1:21002')).toBe(true);
});

test('geo ingress rejects a different site and empty or duplicate targets before probing', async () => {
	const geo = createManifest('geo', 1212, 'minio');

	for (const indices of [[], [2], [0, 0], [-1], [4]]) await expect(waitDataIngress(geo, 0, indices)).rejects.toThrow('ingress_upstreams_invalid');
	await expect(waitDataIngress(geo, 1, [0])).rejects.toThrow('ingress_upstreams_invalid');
	await expect(waitDataIngress(createManifest('site', 1212, 'minio'), 1)).rejects.toThrow('ingress_upstreams_invalid');
});
