import { readFile } from 'node:fs/promises';
import { request } from 'node:https';
import { join } from 'node:path';

import { readManifest, waitFor } from './system';
import type { Manifest } from './model';

/** A live process and one healthy upstream are insufficient for site-wide tests. */
export function ingressBarrier(expected: string[]) {
	const owned = new Set(expected),
		seen = new Set<string>();

	if (!owned.size || owned.size !== expected.length) throw new Error('ingress_upstreams_invalid');
	return (status: number, body: string, upstream: string | null) => {
		const address = upstream?.replace(/^tcp\//, '');

		if (status === 403 && /<Code>AccessDenied<\/Code>/.test(body) && address && owned.has(address)) seen.add(address);
		return seen.size === owned.size;
	};
}

export async function waitDataIngress(manifest: Manifest, site: 0 | 1 = 0, indices?: readonly number[]) {
	const siteIndices = manifest.ports.hydra.map((_, index) => index).filter((index) => !manifest.geo || Math.floor(index / 2) === site);
	const targets = indices ?? siteIndices;

	if ((!manifest.geo && site !== 0) || !targets.length || new Set(targets).size !== targets.length || targets.some((index) => !siteIndices.includes(index)))
		throw new Error('ingress_upstreams_invalid');

	const ca = await readFile(join(manifest.directory, 'private/ca.crt'));
	const url = new URL(`https://localhost:${site === 0 ? manifest.ports.s3Lb : manifest.ports.s3TwoLb}/`);
	const observe = ingressBarrier(
		targets.map((index) => {
			const ports = manifest.ports.hydra[index]!;

			return `127.0.0.1:${manifest.runtimeProfile.frontFaults ? ports.frontS3 : ports.s3}`;
		}),
	);

	let probes = 0;

	await waitFor(
		async () => {
			try {
				return await new Promise<boolean>((resolve, reject) => {
					const call = request(url, { ca, agent: false, timeout: 1000 }, (response) => {
						let body = '';

						response.on('data', (chunk: Buffer) => {
							body += chunk.toString('utf8');

							if (body.length > 4096) call.destroy(new Error('ingress_response_limit'));
						});

						response.on('error', reject);

						response.on('end', () =>
							resolve(observe(response.statusCode ?? 0, body, response.headers['x-hydra-lab-upstream']?.toString() ?? null)),
						);
					});

					call.on('timeout', () => call.destroy(new Error('ingress_probe_timeout')));
					call.on('error', reject);
					probes++;
					call.end();
				});
			} catch {
				return false;
			}
		},
		'owned data ingress targets',
		6000,
	);

	return { ready: true, probes, upstreams: targets.length, scope: 'unsigned auth boundary only; no native S3 requests' };
}

if (import.meta.main) {
	try {
		console.log(JSON.stringify(await waitDataIngress(await readManifest(process.argv[2]))));
	} catch {
		console.error('owned_data_ingress_not_ready');
		process.exitCode = 1;
	}
}
