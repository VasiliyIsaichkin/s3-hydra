import { expect, test } from 'bun:test';

import { validateProto } from './proto.ts';

const header = 'syntax = "proto3"; package fixture.v1; ';

test('valid messages and streaming RPC', () => {
	expect(validateProto(header + 'message A { bytes id = 1; } service R { rpc Read(A) returns (stream A); }').rpcs).toBe(1);
});

test('reject duplicate field tag across oneof', () => {
	expect(() => validateProto(header + 'message A { bytes id = 1; oneof value { bytes data = 1; } }')).toThrow();
});

test('reject undefined field type', () => {
	expect(() => validateProto(header + 'message A { Missing data = 1; }')).toThrow();
});

test('reject enum used as RPC response', () => {
	expect(() => validateProto(header + 'message A {} enum E { E_ZERO = 0; } service R { rpc Read(A) returns (E); }')).toThrow();
});

test('reject unclosed definition and malformed field', () => {
	expect(() => validateProto(header + 'message A { bytes id = 1;')).toThrow();
	expect(() => validateProto(header + 'message A { bytes id = 1 }')).toThrow();
});
