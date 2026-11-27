import { rename, rm, writeFile } from 'node:fs/promises';

const pending = new Map<string, Promise<void>>();

export async function atomicWrite(target: string, text: string, replace = rename): Promise<void> {
	const task = (pending.get(target) ?? Promise.resolve()).then(async () => {
		const temporary = `${target}.tmp-${crypto.randomUUID()}`;

		try {
			await writeFile(temporary, text, { flag: 'wx' });
			await atomicReplace(temporary, target, replace);
		} finally {
			await rm(temporary, { force: true });
		}
	});
	const settled = task.catch(() => {});

	pending.set(target, settled);

	try {
		await task;
	} finally {
		if (pending.get(target) === settled) pending.delete(target);
	}
}

export async function atomicReplace(source: string, target: string, replace = rename): Promise<void> {
	for (let attempt = 0; ; attempt++) {
		try {
			await replace(source, target);

			return;
		} catch (error) {
			const code = (error as NodeJS.ErrnoException).code;

			if (attempt >= 5 || (code !== 'EPERM' && code !== 'EBUSY')) throw error;
			await Bun.sleep(10 * 2 ** attempt);
		}
	}
}
