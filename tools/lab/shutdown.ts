import type { ChildProcess } from 'node:child_process';

import { assertProcessIdentity } from './ownership';
import { identity } from './system';
import type { ProcessRecord } from './model';

export type OwnedChild = { child: ChildProcess; record: ProcessRecord };

export const hasExited = (child: Pick<ChildProcess, 'exitCode' | 'signalCode'>) => child.exitCode !== null || child.signalCode !== null;

export async function stopOwnedChild({ child, record }: OwnedChild, hard = false, timeoutMs = 10000): Promise<void> {
	if (hasExited(child)) return;

	const actual = await identity(record.pid);

	if (!actual) return;
	if (child.pid !== record.pid) throw new Error('ownership_process_mismatch');
	assertProcessIdentity(record, actual);

	if (hasExited(child)) return;

	const exited = new Promise<void>((resolve) => child.once('exit', () => resolve()));

	if (hard || !record.name.startsWith('hydra-')) child.kill('SIGKILL');
	else child.stdin!.end();

	let timeout: ReturnType<typeof setTimeout> | undefined;

	try {
		await Promise.race([
			exited,
			new Promise<never>((_, reject) => {
				timeout = setTimeout(() => reject(new Error(`shutdown_timeout: ${record.name}`)), timeoutMs);
			}),
		]);
	} finally {
		clearTimeout(timeout);
	}

	if (!hard && record.name.startsWith('hydra-') && child.exitCode !== 0) throw new Error(`graceful_shutdown_failed: ${record.name}`);
}

export async function stopOwnedChildren(children: OwnedChild[], timeoutMs = 10000) {
	const hydra = children.filter(({ record }) => record.name.startsWith('hydra-'));
	const dependencies = children.filter(({ record }) => !record.name.startsWith('hydra-'));
	children = [...hydra, ...dependencies];

	// Keep TCP/TLS proxies alive until application drain has completed. A failed
	// application stop still does not prevent cleanup of the remaining children.
	const results = [
		...(await Promise.allSettled(hydra.map((child) => stopOwnedChild(child, false, timeoutMs)))),
		...(await Promise.allSettled(dependencies.map((child) => stopOwnedChild(child, false, timeoutMs)))),
	];
	const failures = results.flatMap((result, index) =>
		result.status === 'rejected'
			? [
					{
						name  : children[index].record.name,
						error : result.reason instanceof Error ? result.reason.message : 'shutdown_failed',
					},
				]
			: [],
	);
	const checks = await Promise.allSettled(
		children.map(async ({ child, record }) => {
			if (hasExited(child)) return undefined;

			const actual = await identity(record.pid);

			if (!actual) return undefined;
			assertProcessIdentity(record, actual);

			return record.name;
		}),
	);
	const alive = checks.flatMap((result, index) => {
		if (result.status === 'fulfilled') return result.value ? [result.value] : [];
		failures.push({ name: children[index].record.name, error: 'shutdown_identity_unconfirmed' });

		return [children[index].record.name];
	});

	return { complete: failures.length === 0 && alive.length === 0, failures, alive };
}
