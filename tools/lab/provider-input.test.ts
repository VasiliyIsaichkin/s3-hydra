import { test, expect } from 'bun:test';

import { readProviderInput, providerTargets } from './provider-input';

const stream = (s: string) => new Response(s).body!;

test('provider probes require a complete explicit bucket scope', () => {
	const a = { endpoint: 'https://storage.example.invalid', bucketName: 'sandbox-a', region: 'test-1' };
	const b = { endpoint: 'https://objects.example.invalid', bucketName: 'sandbox-b', region: 'test-2' };

	expect(providerTargets(JSON.stringify({ selectel: a, yandex: b }))).toEqual({ selectel: a, yandex: b });
	expect(() => providerTargets(undefined)).toThrow('provider_targets_invalid');
	expect(() => providerTargets(JSON.stringify({ selectel: a }))).toThrow('provider_targets_invalid');

	expect(() => providerTargets(JSON.stringify({ selectel: a, yandex: { ...b, endpoint: 'https://user:secret@objects.example.invalid' } }))).toThrow(
		'provider_targets_invalid',
	);
});

test('bounded import never echoes invalid secret JSON', async () => {
	for (const s of ['{"secretAccessKey":"CANARY"', 'x'.repeat(16385), JSON.stringify({ version: 1, providers: [] })])
		await expect(readProviderInput(stream(s))).rejects.toThrow('provider_input_invalid');

	const p = { accessKeyId: 'canary-id', secretAccessKey: 'canary-secret' };

	expect(
		(
			await readProviderInput(
				stream(
					JSON.stringify({
						version   : 1,
						providers : [
							{ name: 'selectel', ...p },
							{ name: 'yandex', ...p },
						],
					}),
				),
			)
		).providers,
	).toHaveLength(2);
});

test('actual Bun stdin parser canary has safe stdout and stderr', async () => {
	const s = JSON.stringify({
		version   : 1,
		providers : [
			{ name: 'selectel', accessKeyId: 'canary-id', secretAccessKey: 'canary-secret' },
			{ name: 'yandex', accessKeyId: 'canary-id2', secretAccessKey: 'canary-secret2' },
		],
	});
	const child = Bun.spawn(['bun', 'tools/lab/provider-input.ts'], { stdin: new TextEncoder().encode(s), stdout: 'pipe', stderr: 'pipe', windowsHide: true });
	const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

	expect(code).toBe(0);
	expect(JSON.parse(out)).toEqual({ status: 'parsed', count: 2 });
	expect(err).toBe('');
	expect(out + err).not.toContain('canary');
});
