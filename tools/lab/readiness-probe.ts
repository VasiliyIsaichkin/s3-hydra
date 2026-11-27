import type { Manifest } from './model';

// Read-only mapping from Caddy's exact owned upstream address to its operations
// port. A caller cannot turn this loopback health adapter into a URL proxy.
export async function readinessProbe(manifest: Manifest, request: Request): Promise<Response> {
	if (request.method !== 'GET') return new Response(null, { status: 405 });

	const target = request.headers.get('x-hydra-lab-health-target');
	const ports = manifest.ports.hydra.find((ports) =>
		[ports.s3, ports.management, ports.operations, ports.frontS3].some((port) => port > 0 && target === `127.0.0.1:${port}`),
	);

	if (!ports) return new Response(null, { status: 403 });

	try {
		const result = await fetch(`http://127.0.0.1:${ports.operations}/readyz`, {
			signal   : AbortSignal.any([request.signal, AbortSignal.timeout(450)]),
			redirect : 'error',
		});

		await result.body?.cancel();

		return new Response(null, { status: result.status === 200 ? 200 : 503 });
	} catch {
		return new Response(null, { status: 503 });
	}
}
