export type ProviderInput = { version: 1; providers: { name: 'selectel' | 'yandex'; accessKeyId: string; secretAccessKey: string }[] };

type Target = { endpoint: string; bucketName: string; region: string };

export function providerTargets(config: string | undefined): Record<'selectel' | 'yandex', Target> {
	try {
		if (!config || config.length > 4096) throw new Error();

		const targets = JSON.parse(config) as Record<'selectel' | 'yandex', Target>;

		if (Object.keys(targets).sort().join(',') !== 'selectel,yandex') throw new Error();
		for (const target of Object.values(targets)) {
			if (Object.keys(target).sort().join(',') !== 'bucketName,endpoint,region') throw new Error();

			const url = new URL(target.endpoint);

			if (
				url.protocol !== 'https:' ||
				url.origin !== target.endpoint ||
				typeof target.bucketName !== 'string' ||
				!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(target.bucketName) ||
				typeof target.region !== 'string' ||
				!/^[a-z0-9][a-z0-9-]{0,62}$/.test(target.region)
			)
				throw new Error();
		}

		return targets;
	} catch {
		throw new Error('provider_targets_invalid');
	}
}

export async function readProviderInput(stream: ReadableStream<Uint8Array>): Promise<ProviderInput> {
	const reader = stream.getReader();
	const chunks: Uint8Array[] = [];

	let size = 0;

	try {
		for (;;) {
			const { done, value } = await reader.read();

			if (done) break;
			size += value.byteLength;

			if (size > 16384) throw new Error();
			chunks.push(value);
		}

		const value: unknown = JSON.parse(Buffer.concat(chunks).toString('utf8'));

		if (!value || typeof value !== 'object') throw new Error();

		const v = value as Record<string, unknown>;

		if (Object.keys(v).sort().join(',') !== 'providers,version' || v.version !== 1 || !Array.isArray(v.providers) || v.providers.length !== 2)
			throw new Error();

		const names = new Set<string>();

		for (const p of v.providers as Record<string, unknown>[]) {
			if (
				!p ||
				Object.keys(p).sort().join(',') !== 'accessKeyId,name,secretAccessKey' ||
				!['selectel', 'yandex'].includes(String(p.name)) ||
				names.has(String(p.name))
			)
				throw new Error();

			names.add(String(p.name));

			for (const field of ['accessKeyId', 'secretAccessKey']) {
				const s = p[field];

				if (typeof s !== 'string' || s.length < 1 || s.length > (field === 'accessKeyId' ? 128 : 4096) || /[\r\n\x00]/.test(s)) throw new Error();
			}
		}

		return v as ProviderInput;
	} catch {
		throw new Error('provider_input_invalid');
	} finally {
		reader.releaseLock();

		for (const c of chunks) c.fill(0);
	}
}

if (import.meta.main) {
	try {
		const input = await readProviderInput(Bun.stdin.stream());

		console.log(JSON.stringify({ status: 'parsed', count: input.providers.length }));
	} catch {
		console.error('provider_input_invalid');
		process.exitCode = 1;
	}
}
