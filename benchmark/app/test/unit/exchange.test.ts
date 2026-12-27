import { ApiError, UpstreamError } from '../../lib/errors.ts';
import { type ExchangeDeps, exchangeToken, parseTokenRequest } from '../../lib/exchange.ts';
import type { GithubClient, GithubUser, Membership } from '../../lib/github.ts';
import { RATE_RULES } from '../../lib/rate-limit.ts';
import {
	hashToken,
	isSubmitToken,
	MAX_ACTIVE_TOKENS,
	TOKEN_LIFETIME_MS,
} from '../../lib/tokens.ts';
import { TOKEN_LIMIT_CODE } from '../../shared/contract.ts';
import { memoryCounters, memoryTokens } from '../fakes.ts';
import assert from 'node:assert';
import { beforeEach, describe, test } from 'node:test';

const GITHUB_TOKEN = 'ghu_0123456789abcdefghij';

function refusedWith(status: number, code: string) {
	return (error: unknown) =>
		error instanceof ApiError && error.statusCode === status && error.code === code;
}

describe('parseTokenRequest', () => {
	test('accepts a GitHub token and a printable name', () => {
		assert.deepStrictEqual(parseTokenRequest({ githubToken: GITHUB_TOKEN, name: ' laptop ' }), {
			githubToken: GITHUB_TOKEN,
			name: 'laptop',
			revokeExisting: false,
		});
	});

	test('accepts revokeExisting as a boolean', () => {
		for (const revokeExisting of [true, false]) {
			assert.strictEqual(
				parseTokenRequest({ githubToken: GITHUB_TOKEN, name: 'laptop', revokeExisting })
					.revokeExisting,
				revokeExisting
			);
		}
	});

	test('refuses anything else', () => {
		for (const body of [
			null,
			{ githubToken: GITHUB_TOKEN },
			{ githubToken: 'short', name: 'x' },
			{ githubToken: `${GITHUB_TOKEN}!`, name: 'x' },
			{ githubToken: GITHUB_TOKEN, name: '' },
			{ githubToken: GITHUB_TOKEN, name: 'a\nb' },
			{ githubToken: GITHUB_TOKEN, name: 'x'.repeat(101) },
			{ githubToken: GITHUB_TOKEN, name: 'x', revokeExisting: 'true' },
			{ githubToken: GITHUB_TOKEN, name: 'x', revokeExisting: 1 },
			{ githubToken: GITHUB_TOKEN, name: 'x', revokeExisting: null },
		]) {
			assert.throws(
				() => parseTokenRequest(body),
				refusedWith(400, 'invalid-request'),
				JSON.stringify(body)
			);
		}
	});
});

describe('exchangeToken', () => {
	let deps: ExchangeDeps & {
		quota: ReturnType<typeof memoryCounters>;
		tokens: ReturnType<typeof memoryTokens>;
	};
	let user: GithubUser | undefined;
	let membership: Membership | Error;
	let calls: string[];
	let revokeFails: boolean;
	const warnings: string[] = [];

	beforeEach(() => {
		user = { id: 7, login: 'alice' };
		membership = { login: 'alice', member: true };
		calls = [];
		revokeFails = false;
		warnings.length = 0;
		const github: GithubClient = {
			async checkUserToken() {
				calls.push('check');
				return user;
			},
			async revokeUserToken() {
				calls.push('revoke');
				if (revokeFails) {
					throw new UpstreamError('revocation failed');
				}
			},
			async membership() {
				calls.push('membership');
				if (membership instanceof Error) {
					throw membership;
				}
				return membership;
			},
		};
		deps = {
			now: () => 1_000_000,
			quota: memoryCounters(),
			github,
			tokens: memoryTokens(),
			warn: (message) => warnings.push(message),
		};
	});

	const exchange = (token = GITHUB_TOKEN, address = '10.0.0.1', revokeExisting?: boolean) =>
		exchangeToken(deps, address, { githubToken: token, name: 'laptop', revokeExisting });
	const withoutAddress = (token: string) =>
		exchangeToken(deps, undefined, { githubToken: token, name: 'laptop' });

	test('issues a token for a member, storing only its hash, and revokes the GitHub token', async () => {
		const response = await exchange();
		assert.ok(isSubmitToken(response.token));
		assert.deepStrictEqual(
			{ ...response, token: undefined },
			{
				token: undefined,
				expiresAt: new Date(1_000_000 + TOKEN_LIFETIME_MS).toISOString(),
				login: 'alice',
				githubId: 7,
			}
		);
		assert.deepStrictEqual(deps.tokens.records, [
			{
				id: hashToken(response.token),
				githubId: 7,
				name: 'laptop',
				createdAt: 1_000_000,
				expiresAt: 1_000_000 + TOKEN_LIFETIME_MS,
				revokedAt: null,
				lastUsedAt: null,
			},
		]);
		assert.deepStrictEqual(calls, ['check', 'membership', 'revoke']);
		assert.ok(!JSON.stringify(deps.tokens.records).includes(GITHUB_TOKEN));
	});

	test('a GitHub token is exchanged once', async () => {
		await exchange();
		await assert.rejects(exchange(), refusedWith(409, 'token-reused'));
		assert.deepStrictEqual(calls, ['check', 'membership', 'revoke']);
	});

	test('a token another App issued is refused and not revoked', async () => {
		user = undefined;
		await assert.rejects(exchange(), refusedWith(401, 'github-token-invalid'));
		assert.deepStrictEqual(calls, ['check']);
	});

	test('a token GitHub could not verify is revoked, since its claim is spent', async () => {
		deps.github.checkUserToken = async () => {
			calls.push('check');
			throw new UpstreamError('GitHub is down');
		};
		await assert.rejects(exchange(), UpstreamError);
		assert.deepStrictEqual(calls, ['check', 'revoke']);
		await assert.rejects(exchange(), refusedWith(409, 'token-reused'));
	});

	test('a non-member is refused and the GitHub token still revoked', async () => {
		membership = { login: 'alice', member: false };
		await assert.rejects(exchange(), refusedWith(403, 'not-a-member'));
		assert.deepStrictEqual(calls, ['check', 'membership', 'revoke']);
		assert.strictEqual(deps.tokens.records.length, 0);
	});

	test('a failed revocation refuses the exchange', async () => {
		revokeFails = true;
		await assert.rejects(exchange(), UpstreamError);
		assert.strictEqual(deps.tokens.records.length, 0);
	});

	test('a failed revocation after a refusal keeps the refusal and warns', async () => {
		revokeFails = true;
		membership = new UpstreamError('down');
		await assert.rejects(exchange(), (error: Error) => error.message === 'down');
		assert.strictEqual(warnings.length, 1);
		assert.ok(!warnings[0].includes(GITHUB_TOKEN));
	});

	test('refuses past the active token cap, counting only unrevoked unexpired tokens', async () => {
		for (let i = 0; i < MAX_ACTIVE_TOKENS; i++) {
			await exchange(`${GITHUB_TOKEN}${i}`);
		}
		await assert.rejects(exchange(`${GITHUB_TOKEN}x`), refusedWith(409, 'token-limit'));
		assert.strictEqual(calls.at(-1), 'revoke');
		deps.tokens.records[0].revokedAt = 1;
		deps.tokens.records[1].expiresAt = 1;
		await exchange(`${GITHUB_TOKEN}y`);
		await exchange(`${GITHUB_TOKEN}z`);
		await assert.rejects(exchange(`${GITHUB_TOKEN}w`), refusedWith(409, 'token-limit'));
	});

	test('the token-limit refusal points at setup --revoke-all', async () => {
		for (let i = 0; i < MAX_ACTIVE_TOKENS; i++) {
			await exchange(`${GITHUB_TOKEN}${i}`);
		}
		await assert.rejects(
			exchange(`${GITHUB_TOKEN}x`),
			(error: Error) =>
				refusedWith(409, TOKEN_LIMIT_CODE)(error) && error.message.includes('setup --revoke-all')
		);
	});

	test('revokeExisting at the cap revokes every active token and issues one', async () => {
		for (let i = 0; i < MAX_ACTIVE_TOKENS; i++) {
			await exchange(`${GITHUB_TOKEN}${i}`);
		}
		deps.tokens.records[0].revokedAt = 5;
		deps.tokens.records.push({
			id: 'other-account',
			githubId: 8,
			name: 'bob',
			createdAt: 1,
			expiresAt: 1_000_000 + TOKEN_LIFETIME_MS,
			revokedAt: null,
			lastUsedAt: null,
		});
		calls = [];
		const response = await exchange(`${GITHUB_TOKEN}x`, '10.0.0.1', true);
		assert.deepStrictEqual(calls, ['check', 'membership', 'revoke']);
		const alice = deps.tokens.records.filter((record) => record.githubId === 7);
		const active = alice.filter((record) => record.revokedAt == null);
		assert.deepStrictEqual(
			active.map((record) => record.id),
			[hashToken(response.token)]
		);
		assert.strictEqual(alice[0].revokedAt, 5);
		assert.ok(alice.slice(1, -1).every((record) => record.revokedAt === 1_000_000));
		assert.strictEqual(
			deps.tokens.records.find((record) => record.githubId === 8)?.revokedAt,
			null
		);
	});

	test('revokeExisting still requires membership and revokes nothing on refusal', async () => {
		await exchange(`${GITHUB_TOKEN}0`);
		membership = { login: 'alice', member: false };
		await assert.rejects(
			exchange(`${GITHUB_TOKEN}x`, '10.0.0.1', true),
			refusedWith(403, 'not-a-member')
		);
		assert.deepStrictEqual(
			deps.tokens.records.map((record) => record.revokedAt),
			[null]
		);
	});

	test('the global and per-address quotas refuse before any GitHub call', async () => {
		for (let i = 0; i < RATE_RULES.exchangeAddress.limit; i++) {
			user = undefined;
			await assert.rejects(
				exchange(`${GITHUB_TOKEN}${i}`),
				refusedWith(401, 'github-token-invalid')
			);
		}
		calls = [];
		await assert.rejects(exchange(`${GITHUB_TOKEN}a`), refusedWith(429, 'rate-limited'));
		await assert.rejects(
			exchange(`${GITHUB_TOKEN}a`, '10.0.0.2'),
			refusedWith(401, 'github-token-invalid')
		);
		for (let i = 0; i < RATE_RULES.exchange.limit; i++) {
			await exchange(`${GITHUB_TOKEN}g${i}`, `10.1.0.${i}`).catch(() => {});
		}
		calls = [];
		await assert.rejects(
			exchange(`${GITHUB_TOKEN}b`, '10.2.0.1'),
			refusedWith(429, 'rate-limited')
		);
		assert.deepStrictEqual(calls, []);
	});

	test('an address past its own quota does not spend the global one', async () => {
		user = undefined;
		for (let i = 0; i < RATE_RULES.exchangeAddress.limit; i++) {
			await assert.rejects(
				exchange(`${GITHUB_TOKEN}${i}`),
				refusedWith(401, 'github-token-invalid')
			);
		}
		for (let i = 0; i < RATE_RULES.exchange.limit * 2; i++) {
			await assert.rejects(exchange(`${GITHUB_TOKEN}x${i}`), refusedWith(429, 'rate-limited'));
		}
		calls = [];
		await assert.rejects(
			exchange(`${GITHUB_TOKEN}other`, '10.0.0.2'),
			refusedWith(401, 'github-token-invalid')
		);
		assert.deepStrictEqual(calls, ['check']);
	});

	test('requests without an address share no per-address key', async () => {
		user = undefined;
		for (let i = 0; i < RATE_RULES.exchangeAddress.limit + 5; i++) {
			await assert.rejects(
				withoutAddress(`${GITHUB_TOKEN}${i}`),
				refusedWith(401, 'github-token-invalid')
			);
		}
		assert.ok(
			[...deps.quota.counts.keys()].every((key) => !key.startsWith('exchange-address:')),
			JSON.stringify([...deps.quota.counts.keys()])
		);
		for (let i = RATE_RULES.exchangeAddress.limit + 5; i < RATE_RULES.exchange.limit; i++) {
			await withoutAddress(`${GITHUB_TOKEN}${i}`).catch(() => {});
		}
		await assert.rejects(withoutAddress(`${GITHUB_TOKEN}last`), refusedWith(429, 'rate-limited'));
	});
});
