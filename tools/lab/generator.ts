export function bytes(seed: number, offset: number, length: number): Uint8Array {
	if (![seed, offset, length].every(Number.isSafeInteger) || offset < 0 || length < 0 || length > 65536) throw new Error('generator_invalid_range');

	const result = new Uint8Array(length);

	for (let index = 0; index < length; index++) {
		const position = offset + index;
		result[index] = (seed + Math.imul(position, 17) + Math.imul(Math.floor(position / 256), 31)) & 255;
	}

	return result;
}

export async function* stream(seed: number, length: number, chunk = 65536): AsyncGenerator<Uint8Array> {
	if (!Number.isSafeInteger(length) || length < 0 || !Number.isInteger(chunk) || chunk < 1 || chunk > 65536) throw new Error('generator_invalid_range');
	for (let offset = 0; offset < length; offset += chunk) yield bytes(seed, offset, Math.min(chunk, length - offset));
}

export function faultSchedule(seed: number) {
	if (!Number.isSafeInteger(seed)) throw new Error('seed_invalid');

	const routes = ['A', 'B', 'PG'];
	const rotate = ((seed % routes.length) + routes.length) % routes.length;

	return routes
		.slice(rotate)
		.concat(routes.slice(0, rotate))
		.map((route, index) => ({
			route,
			order: index,
			seed,
			barrier : `seed-${seed}-${route}`,
			fault   : 'tcp-disable',
		}));
}
