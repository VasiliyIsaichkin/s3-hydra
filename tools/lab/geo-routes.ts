import type { Manifest } from './model';

export async function geoRoute(manifest: Manifest, site: number, index: number, enabled: boolean): Promise<void> {
	if (
		!manifest.geo ||
		!Number.isInteger(site) ||
		site < 0 ||
		site > 1 ||
		!Number.isInteger(index) ||
		index < site * 2 ||
		index > site * 2 + 1 ||
		typeof enabled !== 'boolean'
	)
		throw new Error('geo_route_invalid');

	const name = site === 0 ? 'peer-one' : 'peer-two';
	const response = await fetch(`http://127.0.0.1:${manifest.ports.toxiproxy}/proxies/${name}`, {
		method  : 'POST',
		headers : { 'content-type': 'application/json' },
		body    : JSON.stringify({ upstream: `127.0.0.1:${manifest.ports.hydra[index].peer}`, enabled }),
		signal  : AbortSignal.timeout(3000),
	});

	if (!response.ok) throw new Error('geo_route_failed');
}

export async function geoPg(manifest: Manifest, site: number, enabled: boolean): Promise<void> {
	if (!manifest.geo || !Number.isInteger(site) || site < 0 || site > 1 || typeof enabled !== 'boolean') throw new Error('geo_pg_invalid');

	const name = site === 0 ? 'PG' : 'PG-two';
	const response = await fetch(`http://127.0.0.1:${manifest.ports.toxiproxy}/proxies/${name}`, {
		method  : 'POST',
		headers : { 'content-type': 'application/json' },
		body    : JSON.stringify({ enabled }),
		signal  : AbortSignal.timeout(3000),
	});

	if (!response.ok) throw new Error('geo_pg_failed');
}
