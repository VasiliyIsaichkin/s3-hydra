// V2 changes the salt at each absolute 64KiB block. The M0 generator is kept
// unchanged: its original 64KiB repetition cannot detect 32-bit offset wrap.
export function largeBytes(seed: number, offset: number, length: number): Uint8Array {
	if (![seed, offset, length].every(Number.isSafeInteger) || offset < 0 || length < 0 || length > 65536) throw new Error('large_generator_range');

	const bytes = new Uint8Array(length);

	for (let i = 0; i < length; i++) {
		const p = offset + i;
		const block = Math.floor(p / 65536);
		const mixed = (seed + Math.imul(block, 0x9e3779b1)) >>> 0;
		const salt = (mixed ^ (mixed >>> 16)) & 255;
		bytes[i] = (seed + Math.imul(p, 17) + Math.imul(Math.floor(p / 256), 31) + salt) & 255;
	}

	return bytes;
}

export function oracleBlock(seed: number, block: number): Buffer {
	if (!Number.isSafeInteger(block) || block < 0 || !Number.isSafeInteger(seed)) throw new Error('large_oracle_range');

	const mixed = (BigInt(seed) + BigInt(block) * 2654435761n) & 0xffffffffn;
	const salt = Number((mixed ^ (mixed >> 16n)) & 255n);
	const bytes = Buffer.alloc(65536);

	for (let i = 0; i < bytes.length; i++) bytes[i] = (seed + i * 17 + Math.floor(i / 256) * 31 + salt) % 256;
	return bytes;
}
