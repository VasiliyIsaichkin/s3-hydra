// Проверка объявленного proto3-подмножества контракта, не замена protoc.
import assert from 'node:assert/strict';

type Kind = 'message' | 'enum' | 'service' | 'oneof';
type Frame = { kind: Kind; name: string; owner: string; count: number };

const scalar = new Set('double float int32 int64 uint32 uint64 sint32 sint64 fixed32 fixed64 sfixed32 sfixed64 bool string bytes'.split(' '));

export function validateProto(source: string) {
	const definitions = new Map<string, Kind>();
	const numbers = new Map<string, Set<number>>();
	const names = new Map<string, Set<string>>();
	const stack: Frame[] = [];
	const references: { name: string; rpc: boolean }[] = [];
	const enumNames = new Set<string>();

	let syntax = 0,
		packageCount = 0,
		fields = 0,
		rpcs = 0;

	const lines = source
		.replace(/\/\/[^\n]*/g, '')
		.replace(/([{};])/g, '$1\n')
		.split(/\r?\n/)
		.map((s) => s.trim())
		.filter(Boolean);
	const uniqueName = (owner: string, name: string) => {
		const used = names.get(owner) ?? new Set<string>();

		assert(!used.has(name), `Duplicate name ${owner}.${name}`);
		used.add(name);
		names.set(owner, used);
	};

	for (const line of lines) {
		const frame = stack.at(-1);

		if (line === '}') {
			assert(stack.pop(), 'Unexpected closing brace');
			continue;
		}

		if (!frame && line === 'syntax = "proto3";') {
			syntax++;
			continue;
		}

		if (!frame && /^package [a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*;$/.test(line)) {
			packageCount++;
			continue;
		}

		const definition = /^(message|enum|service) ([A-Za-z_]\w*) \{$/.exec(line);

		if (definition) {
			assert(!frame, 'Nested definitions outside declared subset');

			const [, kind, name] = definition;

			assert(!definitions.has(name!), `Duplicate definition ${name}`);
			definitions.set(name!, kind as Kind);
			stack.push({ kind: kind as Kind, name: name!, owner: name!, count: 0 });
			continue;
		}

		const oneof = /^oneof ([A-Za-z_]\w*) \{$/.exec(line);

		if (oneof) {
			assert(frame?.kind === 'message', 'oneof outside message');
			uniqueName(frame.name, oneof[1]!);
			stack.push({ kind: 'oneof', name: oneof[1]!, owner: frame.name, count: 0 });
			continue;
		}

		assert(frame, `Unexpected top-level declaration: ${line}`);

		if (frame.kind === 'enum') {
			const match = /^([A-Za-z_]\w*) = (-?\d+);$/.exec(line);

			assert(match, `Invalid enum: ${line}`);

			const value = Number(match[2]);

			assert(Number.isSafeInteger(value) && value >= -2147483648 && value <= 2147483647);
			assert(frame.count > 0 || value === 0, 'First proto3 enum value must be zero');
			assert(!enumNames.has(match[1]!), 'Duplicate package enum name');
			enumNames.add(match[1]!);
			uniqueName(frame.owner, match[1]!);

			const used = numbers.get(frame.owner) ?? new Set<number>();

			assert(!used.has(value), 'Duplicate enum value without allow_alias');
			used.add(value);
			numbers.set(frame.owner, used);
			frame.count++;
			continue;
		}

		if (frame.kind === 'service') {
			const rpc = /^rpc ([A-Za-z_]\w*)\(([A-Za-z_]\w*)\) returns \((?:stream )?([A-Za-z_]\w*)\);$/.exec(line);

			assert(rpc, `Invalid RPC: ${line}`);
			uniqueName(frame.name, rpc[1]!);
			references.push({ name: rpc[2]!, rpc: true }, { name: rpc[3]!, rpc: true });
			rpcs++;
			continue;
		}

		const field = /^(repeated )?([A-Za-z_]\w*) ([A-Za-z_]\w*) = (\d+);$/.exec(line);

		assert(field, `Invalid field: ${line}`);
		assert(!(frame.kind === 'oneof' && field[1]), 'repeated field in oneof');

		const tag = Number(field[4]);

		assert(Number.isSafeInteger(tag) && tag > 0 && tag <= 536870911 && !(tag >= 19000 && tag <= 19999), 'Invalid field tag');

		const used = numbers.get(frame.owner) ?? new Set<number>();

		assert(!used.has(tag), `Duplicate field tag ${frame.owner}:${tag}`);
		used.add(tag);
		numbers.set(frame.owner, used);
		uniqueName(frame.owner, field[3]!);
		references.push({ name: field[2]!, rpc: false });
		fields++;
		frame.count++;
	}

	assert(stack.length === 0, 'Unclosed definition');
	assert(syntax === 1 && packageCount === 1, 'Exactly one proto3 syntax/package required');

	for (const ref of references) {
		const kind = definitions.get(ref.name);

		assert(ref.rpc ? kind === 'message' : scalar.has(ref.name) || kind === 'message' || kind === 'enum', `Unknown/invalid type ${ref.name}`);
	}

	return {
		messages : [...definitions.values()].filter((k) => k === 'message').length,
		enums    : [...definitions.values()].filter((k) => k === 'enum').length,
		services : [...definitions.values()].filter((k) => k === 'service').length,
		fields,
		rpcs,
		validation: 'declared-proto3-subset; protoc not invoked',
	};
}
