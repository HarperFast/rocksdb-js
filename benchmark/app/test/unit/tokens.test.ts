import {
	bearerToken,
	generateToken,
	hashToken,
	isActive,
	isSubmitToken,
} from '../../lib/tokens.ts';
import { TOKEN_PREFIX } from '../../shared/contract.ts';
import assert from 'node:assert';
import { createHash } from 'node:crypto';
import { describe, test } from 'node:test';

describe('tokens', () => {
	test('generates distinct prefixed tokens of 32 random bytes', () => {
		const first = generateToken();
		assert.ok(first.startsWith(TOKEN_PREFIX));
		assert.strictEqual(Buffer.from(first.slice(TOKEN_PREFIX.length), 'base64url').length, 32);
		assert.ok(isSubmitToken(first));
		assert.notStrictEqual(generateToken(), first);
	});

	test('recognizes only well-formed submit tokens', () => {
		assert.ok(!isSubmitToken(`${TOKEN_PREFIX}short`));
		assert.ok(!isSubmitToken(`ghu_${'a'.repeat(43)}`));
		assert.ok(!isSubmitToken(`${TOKEN_PREFIX}${'a'.repeat(42)}!`));
	});

	test('hashes with SHA-256', () => {
		assert.strictEqual(hashToken('x'), createHash('sha256').update('x').digest('hex'));
	});

	test('reads only Bearer credentials', () => {
		assert.strictEqual(bearerToken('Bearer abc'), 'abc');
		assert.strictEqual(bearerToken('bearer  abc '), 'abc');
		assert.strictEqual(bearerToken('Basic abc'), undefined);
		assert.strictEqual(bearerToken('Bearer a b'), undefined);
		assert.strictEqual(bearerToken(null), undefined);
	});

	test('a token is active until it expires or is revoked', () => {
		assert.ok(isActive({ expiresAt: 2, revokedAt: null }, 1));
		assert.ok(!isActive({ expiresAt: 1, revokedAt: null }, 1));
		assert.ok(!isActive({ expiresAt: 2, revokedAt: 1 }, 1));
	});
});
