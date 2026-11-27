import { statfs } from 'node:fs/promises';

import { binaries, images, root } from './model';
import { command, docker } from './system';

export async function doctor() {
	if (process.platform !== 'win32') throw new Error('platform_unavailable: требуется Windows/MSVC');
	if (process.env.NODE_TLS_REJECT_UNAUTHORIZED === '0') throw new Error('global_tls_disable_forbidden');

	const context = JSON.parse(await docker(['context', 'inspect', 'desktop-linux'])) as { Endpoints: { docker: { Host: string } } }[];

	if (context.length !== 1 || !/^npipe:\/\/.*\/pipe\/dockerDesktopLinuxEngine$/i.test(context[0].Endpoints.docker.Host))
		throw new Error('docker_context_not_local_npipe');

	const info = JSON.parse(await docker(['info', '--format', '{{json .}}'])) as { OSType: string; NCPU: number; MemTotal: number };

	if (info.OSType !== 'linux' || info.NCPU < 2 || info.MemTotal < 4 * 1024 ** 3) throw new Error('docker_resources_insufficient');

	const versions = {
		bun       : Bun.version,
		rust      : await command(['rustc', '--version']),
		cargo     : await command(['cargo', '--version']),
		compose   : await docker(['compose', 'version', '--short']),
		caddy     : await command([binaries.caddy, 'version']),
		toxiproxy : await command([binaries.toxiproxy, '-version']),
	};

	if (
		versions.bun !== '1.4.4' ||
		!versions.rust.startsWith('rustc 1.99.1 ') ||
		!versions.caddy.startsWith('v2.11.7 ') ||
		!versions.toxiproxy.includes('2.13.0')
	)
		throw new Error('tool_version_mismatch');

	const expected = {
		[images.pg]: 'sha256:bbf83594798e144bff365a9c191c5d779f181fb3135902064ab8ff11918020fc',
		[images.s3]: 'sha256:ab01a6946750f451ca215a47e91030695b260e4003b8a5a6201d25029b8fca92',
	};

	for (const [image, digest] of Object.entries(expected)) {
		const details = JSON.parse(await docker(['image', 'inspect', image])) as { RepoDigests: string[] }[];

		if (!details[0].RepoDigests.some((value) => value.endsWith(`@${digest}`))) throw new Error('fixture_image_mismatch');
	}

	const fs = await statfs(root);
	const freeDiskBytes = fs.bavail * fs.bsize;

	if (freeDiskBytes < 5 * 1024 ** 3) throw new Error('disk_resources_insufficient');
	return {
		versions,
		docker: { context: 'desktop-linux', endpoint: context[0].Endpoints.docker.Host, cpus: info.NCPU, memoryBytes: info.MemTotal },
		freeDiskBytes,
		images: expected,
	};
}
