import { ApiError } from '../../lib/errors.ts';
import {
	LONGEST_WINDOW_MS,
	RATE_RULES,
	rateLimitKey,
	reserve,
	reserveForAddress,
} from '../../lib/rate-limit.ts';
import { memoryCounters } from '../fakes.ts';
import assert from 'node:assert';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

describe('rate limits', () => {
	test('keys a fixed window per scope and subject', () => {
		const rule = { scope: 'x', limit: 1, windowMs: 1000 };
		assert.strictEqual(rateLimitKey(rule, 7, 999), 'x:7:0');
		assert.strictEqual(rateLimitKey(rule, 7, 1000), 'x:7:1');
	});

	test('admits up to the limit per window, then refuses with 429', async () => {
		const store = memoryCounters();
		const rule = { scope: 'x', limit: 2, windowMs: 1000 };
		await reserve(store, rule, 'a', 0);
		await reserve(store, rule, 'a', 1);
		await assert.rejects(
			reserve(store, rule, 'a', 2),
			(error) => error instanceof ApiError && error.statusCode === 429
		);
		await reserve(store, rule, 'b', 2);
		await reserve(store, rule, 'a', 1000);
	});

	test('meters requests with no address together only when the route names a fallback', async () => {
		const store = memoryCounters();
		const rule = { scope: 'x', limit: 1, windowMs: 1000 };
		const unaddressed = { scope: 'y', limit: 2, windowMs: 1000 };
		const limited = (error: unknown) => error instanceof ApiError && error.statusCode === 429;
		await reserveForAddress(store, rule, 'a', 0, unaddressed);
		await assert.rejects(reserveForAddress(store, rule, 'a', 0, unaddressed), limited);
		await reserveForAddress(store, rule, undefined, 0, unaddressed);
		await reserveForAddress(store, rule, undefined, 0, unaddressed);
		await assert.rejects(reserveForAddress(store, rule, undefined, 0, unaddressed), limited);
		for (let i = 0; i < 3; i++) {
			await reserveForAddress(store, rule, undefined, 0);
		}
	});

	test('no window outlasts the RateLimit table expiration', () => {
		const schema = readFileSync(new URL('../../schema.graphql', import.meta.url), 'utf8');
		const expiration = Number(/type RateLimit @table\(expiration: (\d+)\)/.exec(schema)?.[1]);
		assert.ok(expiration * 1000 >= LONGEST_WINDOW_MS);
		for (const rule of Object.values(RATE_RULES)) {
			assert.ok(rule.windowMs <= LONGEST_WINDOW_MS, rule.scope);
		}
	});
});
