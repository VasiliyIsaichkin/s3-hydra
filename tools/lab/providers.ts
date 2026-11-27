import { readFile, mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { databaseEnvironment } from './database';
import { root, binaries, type Manifest } from './model';
import { providerTargets, readProviderInput } from './provider-input';
import { providerResults } from './provider-results';

export async function providerChecks(manifest: Manifest) {
	const targets = providerTargets(process.env.HYDRA_LAB_PROVIDER_TARGETS_JSON);
	const input = await readProviderInput(Bun.stdin.stream());
	const canaries = input.providers.flatMap((p) => [p.accessKeyId, p.secretAccessKey]);
	const origin = `https://localhost:${manifest.ports.managementLb}`;
	const ca = await readFile(join(manifest.directory, 'private/ca.crt'), 'utf8');
	const env = {
		...process.env,
		...(await databaseEnvironment(manifest)),
		HYDRA_LAB_LOGIN    : 'provider-lab-admin',
		HYDRA_LAB_PASSWORD : 'synthetic-provider-lab-password',
	};
	const bootstrap = Bun.spawn([binaries.hydra, 'bootstrap-admin', '--config', join(manifest.directory, 'hydra-0.json')], {
		env,
		stdout      : 'pipe',
		stderr      : 'pipe',
		windowsHide : true,
	});
	const bout = await new Response(bootstrap.stdout).text();
	const berr = await new Response(bootstrap.stderr).text();

	if ((await bootstrap.exited) !== 0 || canaries.some((v) => (bout + berr).includes(v))) throw new Error('provider_bootstrap_failed');

	let cookie = '',
		csrf = '';

	const request = async (method: string, path: string, body?: unknown) => {
		const r = await fetch(origin + '/api/v1' + path, {
			method,
			headers : { origin, 'content-type': 'application/json', 'idempotency-key': crypto.randomUUID(), cookie, 'x-csrf-token': csrf },
			body    : body === undefined ? undefined : JSON.stringify(body),
			tls     : { ca, rejectUnauthorized: true },
			signal  : AbortSignal.timeout(10000),
		});
		const text = await r.text();

		if (canaries.some((v) => text.includes(v))) throw new Error('provider_secret_leak');
		if (!r.ok) throw new Error(`provider_management_http_${r.status}`);
		return { data: JSON.parse(text) as Record<string, unknown>, headers: r.headers };
	};
	const session = await request('POST', '/auth/login', { login: env.HYDRA_LAB_LOGIN, password: env.HYDRA_LAB_PASSWORD });
	cookie = session.headers.get('set-cookie')!.split(';')[0];
	csrf = String(session.data.csrfToken);

	const imported: { name: string; sourceId: string; credentialId: string; operationId: string }[] = [];

	// Import both profiles before diagnostics. Only ciphertext reaches PostgreSQL.
	for (const p of input.providers) {
		const credential = await request('POST', '/credentials', {
			name    : `P04 ${p.name}`,
			keyPair : { accessKeyId: p.accessKeyId, secretAccessKey: p.secretAccessKey },
		});
		const source = await request('POST', '/sources', {
			name: `P04 ${p.name}`,
			...targets[p.name],
			addressingStyle : 'path',
			verifyTls       : true,
			credentialId    : credential.data.id,
		});

		imported.push({
			name         : p.name,
			sourceId     : String((source.data.targets as { resourceId: string }[])[0].resourceId),
			credentialId : String(credential.data.id),
			operationId  : String(source.data.id),
		});
	}

	const directory = join(root, '.local/results', manifest.runId);

	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, 'P04-import.json'), JSON.stringify({ runId: manifest.runId, imported }, null, 2) + '\n');

	return providerResults(
		directory,
		manifest.runId,
		imported.map((p) => p.name),
		canaries,
		async (name) => {
			const p = imported.find((p) => p.name === name)!;
			const child = Bun.spawn(
				[join(root, 'target/debug/hydra-source-probe.exe'), '--config', join(manifest.directory, 'hydra-0.json'), '--operation', p.operationId],
				{ env, stdout: 'pipe', stderr: 'pipe', windowsHide: true },
			);
			const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);

			return { out, err, code };
		},
	);
}
