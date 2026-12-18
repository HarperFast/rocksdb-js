import { ApiError } from '../../lib/errors.ts';
import {
	authenticateBearer,
	bearerToken,
	generateToken,
	hashToken,
	isActive,
	isSubmitToken,
	LAST_USE_INTERVAL_MS,
	SUBMITTER_USERNAME,
	type TokenLookup,
	type TokenRecord,
} from '../../lib/tokens.ts';
import { TOKEN_PREFIX } from '../../shared/contract.ts';
import assert from 'node:assert';
import { createHash } from 'node:crypto';
import { describe, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';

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

describe('authenticateBearer', () => {
	const token = generateToken();
	const record: TokenRecord = {
		id: hashToken(token),
		githubId: 7,
		name: 'laptop',
		createdAt: 1,
		expiresAt: 10_000,
		revokedAt: null,
		lastUsedAt: null,
	};
	const request = (username = SUBMITTER_USERNAME, authorization = `Bearer ${token}`) => ({
		user: { username },
		headers: { get: (name: string) => (name === 'authorization' ? authorization : null) },
	});

	function lookup(
		touch: TokenLookup['touch'],
		stored: TokenRecord = record
	): TokenLookup & { touched: string[] } {
		const touched: string[] = [];
		return {
			touched,
			async get(id) {
				return id === stored.id ? stored : undefined;
			},
			touch(id, now) {
				touched.push(id);
				return touch(id, now);
			},
		};
	}

	const noRecordError = (error: unknown) => assert.fail(`unexpected record error: ${error}`);

	test('returns the token record without waiting on the last-use write', async () => {
		const tokens = lookup(() => new Promise(() => {}));
		const authenticated = await Promise.race([
			authenticateBearer(tokens, request(), 5, { recordUse: true, onRecordError: noRecordError }),
			sleep(1000).then(() => assert.fail('waited on the last-use write')),
		]);
		assert.strictEqual(authenticated, record);
		await sleep(0);
		assert.deepStrictEqual(tokens.touched, [record.id]);
	});

	test('a failed last-use write only reports', async () => {
		const errors: unknown[] = [];
		const tokens = lookup(async () => {
			throw new Error('write failed');
		});
		const authenticated = await authenticateBearer(tokens, request(), 5, {
			recordUse: true,
			onRecordError: (error) => errors.push(error),
		});
		assert.strictEqual(authenticated, record);
		await sleep(0);
		assert.strictEqual(errors.length, 1);
	});

	test('records nothing when asked not to', async () => {
		const tokens = lookup(async () => {});
		await authenticateBearer(tokens, request(), 5, {
			recordUse: false,
			onRecordError: noRecordError,
		});
		await sleep(0);
		assert.deepStrictEqual(tokens.touched, []);
	});

	test('writes the last use only when it is missing or older than the interval', async () => {
		const options = { recordUse: true, onRecordError: noRecordError };
		const usedAt = 1_000;
		const used = { ...record, expiresAt: usedAt + 2 * LAST_USE_INTERVAL_MS, lastUsedAt: usedAt };
		for (const [now, writes] of [
			[usedAt + LAST_USE_INTERVAL_MS, false],
			[usedAt + LAST_USE_INTERVAL_MS + 1, true],
		] as const) {
			const tokens = lookup(async () => {}, used);
			await authenticateBearer(tokens, request(), now, options);
			await sleep(0);
			assert.deepStrictEqual(tokens.touched, writes ? [record.id] : [], String(now));
		}
	});

	test('refuses another user, another credential, or an inactive token', async () => {
		const tokens = lookup(async () => {});
		const options = { recordUse: true, onRecordError: noRecordError };
		for (const [refused, now] of [
			[request('admin'), 5],
			[request(SUBMITTER_USERNAME, 'Basic abc'), 5],
			[request(SUBMITTER_USERNAME, `Bearer ${generateToken()}`), 5],
			[request(), 10_000],
		] as const) {
			await assert.rejects(
				authenticateBearer(tokens, refused, now, options),
				(error) => error instanceof ApiError && error.statusCode === 401
			);
		}
		assert.deepStrictEqual(tokens.touched, []);
	});
});
