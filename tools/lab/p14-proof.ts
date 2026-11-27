import { join } from 'node:path';

import { atomicWrite } from './atomic';
import { root } from './model';
import { assertSecretOutputAbsent } from './secret-output';

export async function sha256(path: string) {
	const hash = new Bun.CryptoHasher('sha256');

	for await (const bytes of Bun.file(path).stream()) hash.update(bytes);
	return hash.digest('hex');
}

export async function writeProof(path: string, value: unknown) {
	await atomicWrite(path, JSON.stringify(value, null, 2) + '\n');
}

export async function recordCommand(
	directory : string,
	name      : string,
	argv      : string[],
	options   : { env?: NodeJS.ProcessEnv; canaries?: (string | undefined)[]; timeout?: number } = {},
) {
	const child = Bun.spawn(argv, {
		cwd         : root,
		env         : { ...process.env, ...options.env },
		stdout      : 'pipe',
		stderr      : 'pipe',
		windowsHide : true,
		timeout     : options.timeout ?? 600000,
	});
	const [out, err, exit] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

	const raw = out + '\n' + err + `\nexit=${exit}\n`;

	assertSecretOutputAbsent(raw, options.canaries ?? []);

	const path = join(directory, name);

	await Bun.write(path, raw);

	return { argv, out, exit, file: name, sha256: await sha256(path) };
}
