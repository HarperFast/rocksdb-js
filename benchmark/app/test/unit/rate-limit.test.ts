import { ApiError } from '../../lib/errors.ts';
import {
	addressSubject,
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

	test('keys an IPv6 address on its /64 and an IPv4-mapped address on its IPv4 form', () => {
		assert.strictEqual(addressSubject('2001:db8:1:2::1'), '2001:db8:1:2::/64');
		assert.strictEqual(
			addressSubject('2001:0db8:0001:0002:ffff:ffff:ffff:ffff'),
			'2001:db8:1:2::/64'
		);
		assert.strictEqual(addressSubject('2001:db8:1:3::1'), '2001:db8:1:3::/64');
		assert.strictEqual(addressSubject('::1'), '0:0:0:0::/64');
		assert.strictEqual(addressSubject('fe80::1%eth0'), 'fe80:0:0:0::/64');
		assert.strictEqual(addressSubject('2001:db8::1.2.3.4'), '2001:db8:0:0::/64');
		assert.strictEqual(addressSubject('::ffff:192.0.2.7'), '192.0.2.7');
		assert.strictEqual(addressSubject('0:0:0:0:0:ffff:c000:207'), '192.0.2.7');
		assert.strictEqual(addressSubject('192.0.2.7'), '192.0.2.7');
	});

	test('addresses in one IPv6 /64 share a slot, and a mapped address shares its IPv4 slot', async () => {
		const store = memoryCounters();
		const rule = { scope: 'x', limit: 1, windowMs: 1000 };
		const limited = (error: unknown) => error instanceof ApiError && error.statusCode === 429;
		await reserveForAddress(store, rule, '2001:db8:1:2::1', 0);
		await assert.rejects(reserveForAddress(store, rule, '2001:db8:1:2:abcd::9', 0), limited);
		await reserveForAddress(store, rule, '2001:db8:1:3::1', 0);
		await reserveForAddress(store, rule, '192.0.2.7', 0);
		await assert.rejects(reserveForAddress(store, rule, '::ffff:192.0.2.7', 0), limited);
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
