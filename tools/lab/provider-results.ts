import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
export type NativeOutput = { out: string; err: string; code: number };

export async function providerResults(directory: string, runId: string, names: string[], canaries: string[], run: (name: string) => Promise<NativeOutput>) {
	const reports: { name: string; exitCode: number; result: unknown; status: 'PASS' | 'FAIL' }[] = [];

	for (const name of names) {
		let output: NativeOutput;

		try {
			output = await run(name);
		} catch {
			output = { out: '', err: '', code: 1 };
		}

		const leak = canaries.some((value) => (output.out + output.err).includes(value));

		let result: unknown;

		try {
			result = leak ? { status: 'FAIL', error: 'provider_secret_leak' } : JSON.parse(output.out);
		} catch {
			result = { status: 'FAIL', error: 'native_runner_invalid_json' };
		}

		const valid =
			typeof result === 'object' &&
			result !== null &&
			'status' in result &&
			result.status === 'PASS' &&
			'cleanup' in result &&
			result.cleanup === 'clean';
		const report = { name, exitCode: output.code, result, status: output.code === 0 && valid && !leak ? ('PASS' as const) : ('FAIL' as const) };

		reports.push(report);
		await writeFile(join(directory, `P04-${name}.json`), JSON.stringify(report, null, 2) + '\n');
	}

	const result = { stage: 'P04', runId, checkedAt: new Date().toISOString(), status: reports.every((r) => r.status === 'PASS') ? 'PASS' : 'FAIL', reports };

	await writeFile(join(directory, 'P04.json'), JSON.stringify(result, null, 2) + '\n');

	return result;
}

export function resultExitCode(result: unknown): number {
	if (typeof result !== 'object' || result === null) return 0;
	if ('exitCode' in result && typeof result.exitCode === 'number') return result.exitCode;
	return 'status' in result && result.status === 'FAIL' ? 1 : 0;
}
