import { createHash } from 'node:crypto';

/** Independent key-stream oracle; it does not call MetadataFixture or Rust. */
export function streamOracle(count: number) {
	if (!Number.isSafeInteger(count) || count < 1 || count > 30000000) throw new Error('stream_oracle_count');

	const hash = createHash('sha256');

	for (let first = 0; first < count; first += 1000) {
		let page = '';

		for (let n = first; n < Math.min(count, first + 1000); n++) page += `photo-${String(n).padStart(8, '0')}\n`;
		hash.update(page);
	}

	return { count, sha256: hash.digest('hex') };
}

if (import.meta.main) console.log(JSON.stringify(streamOracle(Number(process.argv[2]))));
