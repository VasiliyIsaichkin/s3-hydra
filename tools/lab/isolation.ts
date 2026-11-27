import { createHash } from 'node:crypto';
import { readFile, stat } from 'node:fs/promises';
import { join } from 'node:path';

export async function caddyGlobalSnapshot() {
	const directory = process.env.APPDATA;

	if (!directory) throw new Error('appdata_unavailable');
	return Promise.all(
		['autosave.json', 'instance.uuid', 'last_clean.json'].map(async (name) => {
			const path = join(directory, 'Caddy', name);

			try {
				const info = await stat(path);

				return {
					path,
					exists     : true,
					modifiedAt : info.mtime.toISOString(),
					sha256     : createHash('sha256')
						.update(await readFile(path))
						.digest('hex'),
				};
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
				return { path, exists: false };
			}
		}),
	);
}
