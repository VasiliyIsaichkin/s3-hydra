import { join } from 'node:path';

import { images, type Manifest } from './model';
import { assertResources } from './resources';
import { docker, labelArgs } from './system';

// Additional isolated certificates exercise trust overlap and a foreign installation.
// CA keys stay in the owned TLS volume; nothing enters the system trust store.
export async function peerCertificate(manifest: Manifest, name: string, site: string, installation: string, ca = 'ca'): Promise<void> {
	if (!manifest.geo) throw new Error('peer_pki_requires_geo');
	if (!/^[a-z0-9-]{1,64}$/.test(name) || !['ca', 'wrong-ca'].includes(ca) || ![site, installation].every((v) => /^[a-f0-9-]{36}$/.test(v)))
		throw new Error('peer_pki_scope');

	await assertResources(manifest, false);

	const volume = manifest.volumes.find((v) => v.role === 'tls')!.name;
	const run = async (entry: string, args: string[]) =>
		docker([
			'run',
			'--rm',
			'--name',
			`${manifest.project}-peer-pki-${crypto.randomUUID()}`,
			...labelArgs(manifest.runId),
			'--network',
			'none',
			'--read-only',
			'--cap-drop',
			'ALL',
			'--security-opt',
			'no-new-privileges',
			'--mount',
			`type=volume,src=${volume},dst=/tls`,
			'--mount',
			`type=bind,src=${join(manifest.directory, 'private')},dst=/export`,
			'--entrypoint',
			entry,
			images.pg,
			...args,
		]);

	{
		if (await Bun.file(join(manifest.directory, `private/${name}.crt`)).exists()) throw new Error('peer_pki_already_exists');

		const dns = `s${site.replaceAll('-', '')}.i${installation.replaceAll('-', '')}.peer.s3-hydra.invalid`;

		await run('openssl', [
			'req',
			'-newkey',
			'rsa:2048',
			'-nodes',
			'-keyout',
			`/tls/${name}.key`,
			'-out',
			`/tls/${name}.csr`,
			'-subj',
			'/CN=peer',
			'-addext',
			`subjectAltName=DNS:${dns}`,
			'-addext',
			'extendedKeyUsage=serverAuth,clientAuth',
		]);

		await run('openssl', [
			'x509',
			'-req',
			'-in',
			`/tls/${name}.csr`,
			'-CA',
			`/tls/${ca}.crt`,
			'-CAkey',
			`/tls/${ca}.key`,
			'-CAcreateserial',
			'-out',
			`/tls/${name}.crt`,
			'-days',
			'2',
			'-copy_extensions',
			'copy',
		]);

		await run('chmod', ['0600', `/tls/${name}.key`]);

		for (const ext of ['crt', 'key']) await run('cp', [`/tls/${name}.${ext}`, `/export/${name}.${ext}`]);
	}
}

export async function peerTestPki(manifest: Manifest): Promise<void> {
	if (!manifest.geo) throw new Error('peer_pki_requires_geo');
	for (const [name, site, installation, ca] of [
		['peer-next-0', manifest.geo.sites[0].id, manifest.installationId, 'wrong-ca'],
		['peer-next-1', manifest.geo.sites[1].id, manifest.installationId, 'wrong-ca'],
		['peer-foreign-1', manifest.geo.sites[1].id, '00000000-0000-0000-0000-000000000001', 'ca'],
		['peer-third', '00000000-0000-4000-8000-000000000013', manifest.installationId, 'ca'],
	])
		await peerCertificate(manifest, name!, site!, installation!, ca!);

	await Bun.write(
		join(manifest.directory, 'private/peer-trust.crt'),
		(await Bun.file(join(manifest.directory, 'private/ca.crt')).text()) + (await Bun.file(join(manifest.directory, 'private/wrong-ca.crt')).text()),
	);
}
