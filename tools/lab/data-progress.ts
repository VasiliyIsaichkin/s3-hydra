import { atomicWrite } from './atomic';

/** Persist fixed registry IDs only. Raw output still waits for final canary scanning. */
export async function collectProgress(stream: ReadableStream<Uint8Array>, path: string, allowed: ReadonlySet<string>): Promise<string> {
	const decoder = new TextDecoder();
	const raw: string[] = [];
	const completed = new Set<string>();

	let pending = '';

	for await (const chunk of stream) {
		const text = decoder.decode(chunk, { stream: true });

		raw.push(text);
		pending += text;

		let changed = false;

		for (let at = pending.indexOf('\n'); at >= 0; at = pending.indexOf('\n')) {
			const line = pending.slice(0, at);
			pending = pending.slice(at + 1);

			const marker = line.indexOf('p10_evidence: ');

			if (marker < 0) continue;
			try {
				const value = JSON.parse(line.slice(marker + 14)) as { variants?: { id?: unknown; pass?: unknown }[] };

				if (!Array.isArray(value.variants)) continue;
				for (const variant of value.variants)
					if (typeof variant.id === 'string' && variant.pass === true && allowed.has(variant.id) && !completed.has(variant.id)) {
						completed.add(variant.id);
						changed = true;
					}
			} catch {
				/* Partial/non-JSON test diagnostics are not progress evidence. */
			}
		}

		if (pending.length > 1048576) pending = '';
		if (changed)
			try {
				await atomicWrite(
					path,
					JSON.stringify(
						{
							scope             : 'partial stdout IDs only; not a phase verdict',
							updatedAt         : new Date().toISOString(),
							completedVariants : [...completed].sort(),
						},
						null,
						2,
					) + '\n',
				);
			} catch {
				/* Optional progress must never interrupt pipe draining or strand the test child. */
			}
	}

	raw.push(decoder.decode());

	return raw.join('');
}
