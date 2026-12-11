import { canonicalJson, runKey } from '../../lib/canonical-json.ts';
import { resultDocument } from '../fixtures.ts';
import assert from 'node:assert';
import { describe, test } from 'node:test';

describe('canonicalJson', () => {
	test('sorts keys by UTF-16 code unit at every depth and keeps array order', () => {
		assert.strictEqual(
			canonicalJson({ b: [{ z: 1, a: 2 }, 3], a: 'x', B: null, é: true, '😀': 1, '￿': 2 }),
			'{"B":null,"a":"x","b":[{"a":2,"z":1},3],"é":true,"😀":1,"￿":2}'
		);
	});

	test('serializes primitives as JSON.stringify does', () => {
		assert.strictEqual(canonicalJson('a"\n'), JSON.stringify('a"\n'));
		assert.strictEqual(canonicalJson(1.5e-7), JSON.stringify(1.5e-7));
		assert.strictEqual(canonicalJson([]), '[]');
		assert.strictEqual(canonicalJson({}), '{}');
	});

	test('refuses values JSON cannot represent', () => {
		for (const value of [undefined, () => 1, Infinity, NaN, 1n, Symbol('x')]) {
			assert.throws(() => canonicalJson({ value }), TypeError);
		}
	});
});

describe('runKey', () => {
	test('ignores key order', () => {
		const document = resultDocument();
		const reordered = JSON.parse(
			JSON.stringify(Object.fromEntries(Object.entries(document).reverse()))
		);
		assert.strictEqual(runKey(7, reordered), runKey(7, document));
	});

	test('differs by submitter and by content', () => {
		const document = resultDocument();
		assert.notStrictEqual(runKey(7, document), runKey(8, document));
		assert.notStrictEqual(runKey(7, document), runKey(7, { ...document, durationMs: 1 }));
		assert.match(runKey(7, document), /^[0-9a-f]{64}$/);
	});
});
