import { expect, test } from 'bun:test';

import { largeBytes, oracleBlock } from './large-generator';

test('large generator uses absolute offsets across four GiB and agrees with independent BigInt oracle', () => {
	for (const offset of [0, 65530, 2 ** 32 - 65536, 2 ** 32, 6 * 1024 ** 3 - 65536]) {
		const block = Math.floor(offset / 65536);
		const expected = oracleBlock(808, block);
		const at = offset % 65536;

		expect(largeBytes(808, offset, Math.min(64, 65536 - at))).toEqual(expected.subarray(at, at + Math.min(64, 65536 - at)));
	}

	expect(largeBytes(808, 0, 64)).not.toEqual(largeBytes(808, 2 ** 32, 64));
});
