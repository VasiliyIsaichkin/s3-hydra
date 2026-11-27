import { expect, test } from 'bun:test';

import { parseCredits } from './large-resources';
import { assertProcessIdentity, isReusedPid } from './ownership';

test('retired helper identity needs a proven new start time; unknown identity remains closed', () => {
	const expected = { pid: 123, executable: 'C:/lab/bun.exe', startedAt: '2026-11-02T00:00:00.000Z' };

	expect(isReusedPid(expected, { ...expected, startedAt: '2026-11-02T00:01:00.000Z' })).toBe(true);
	expect(isReusedPid(expected, expected)).toBe(false);
	expect(isReusedPid(expected, { ...expected, startedAt: '' })).toBe(false);
	expect(isReusedPid(expected, { ...expected, startedAt: 'invalid' })).toBe(false);
	expect(isReusedPid(expected, { ...expected, startedAt: '2026-11-01T23:59:00.000Z' })).toBe(false);
	expect(isReusedPid(expected, { ...expected, startedAt: '2026-11-02T01:00:00.000+01:00' })).toBe(false);

	const foreign = { ...expected, executable: 'C:/foreign/bun.exe' };

	expect(isReusedPid(expected, foreign)).toBe(false);
	expect(() => assertProcessIdentity(expected, foreign)).toThrow('ownership_process_mismatch');
});

test('large evidence requires real finite credit metrics and the original 64MiB budget', () => {
	const metrics =
		's3_hydra_body_credit_limit_bytes 67108864\ns3_hydra_body_credit_in_use_bytes 1048576\ns3_hydra_body_credit_observed_high_water_bytes 2097152\n';

	expect(parseCredits(metrics).s3_hydra_body_credit_limit_bytes).toBe(67108864);

	for (const text of ['', metrics.replace('67108864', '134217728'), metrics.replace('1048576', 'NaN'), metrics.replace('2097152', '999999999')])
		expect(() => parseCredits(text)).toThrow();
});

test('P10 resource evidence validates the configured N1/N2/N4 budget without relaxing legacy large checks', () => {
	for (const limit of [33554432, 67108864, 134217728]) {
		const metrics = `s3_hydra_body_credit_limit_bytes ${limit}\ns3_hydra_body_credit_in_use_bytes 1024\ns3_hydra_body_credit_observed_high_water_bytes 2048\n`;

		expect(parseCredits(metrics, limit).s3_hydra_body_credit_limit_bytes).toBe(limit);
		expect(() => parseCredits(metrics, limit / 2)).toThrow();
	}
});
