import { TOKEN_LIMIT_CODE, type TokenRequest, type TokenResponse } from '../shared/contract.ts';
import { ApiError } from './errors.ts';
import type { GithubClient } from './github.ts';
import { isRecord } from './http.ts';
import { type CounterStore, RATE_RULES, reserve } from './rate-limit.ts';
import { requireMember } from './submit.ts';
import {
	generateToken,
	hashToken,
	MAX_ACTIVE_TOKENS,
	TOKEN_LIFETIME_MS,
	type TokenRecord,
} from './tokens.ts';

export interface TokenStore {
	activeCount(githubId: number, now: number): Promise<number>;
	/**
	 * Stores `record` unless its account already holds `limit` active tokens, atomically per account;
	 * true when it stored it.
	 */
	create(record: TokenRecord, limit: number, now: number): Promise<boolean>;
	/**
	 * Revokes every active token of `record`'s account and stores `record`, atomically with `create`
	 * for the same account.
	 */
	replaceAll(record: TokenRecord, now: number): Promise<void>;
}

export interface ExchangeDeps {
	now: () => number;
	/** Rate-limit counters; a key reserved with limit 1 is also a single-use claim. */
	quota: CounterStore;
	github: GithubClient;
	tokens: TokenStore;
	/** Reports a revocation that failed after the exchange had already been refused. */
	warn: (message: string) => void;
}

const MAX_NAME_LENGTH = 100;

export function parseTokenRequest(body: unknown): TokenRequest {
	if (
		!isRecord(body) ||
		typeof body.githubToken !== 'string' ||
		!/^[A-Za-z0-9_]{20,255}$/.test(body.githubToken) ||
		typeof body.name !== 'string' ||
		(body.revokeExisting !== undefined && typeof body.revokeExisting !== 'boolean')
	) {
		throw new ApiError(400, 'invalid-request', 'Expected { githubToken, name, revokeExisting? }');
	}
	const name = body.name.trim();
	// oxlint-disable-next-line no-control-regex
	if (!name || name.length > MAX_NAME_LENGTH || /[\u0000-\u001f\u007f]/.test(name)) {
		throw new ApiError(
			400,
			'invalid-request',
			`name must be 1 to ${MAX_NAME_LENGTH} printable characters`
		);
	}
	return { githubToken: body.githubToken, name, revokeExisting: body.revokeExisting === true };
}

function tokenLimitError(): ApiError {
	return new ApiError(
		409,
		TOKEN_LIMIT_CODE,
		`This account already holds ${MAX_ACTIVE_TOKENS} active tokens; run \`rocksdb-js-bench setup --revoke-all\` to revoke them all (signing out every machine) and issue a new one`
	);
}

/**
 * Exchanges a GitHub device-flow user token for a submit token. The global and per-address quotas
 * are reserved before any GitHub call, and the GitHub token is claimed once, so a replay is refused
 * without reaching GitHub. Once GitHub confirms this App issued the token, it is revoked whatever
 * the outcome, and it is never stored or logged. `revokeExisting` skips the token cap: the new
 * token replaces every token the account holds.
 */
export async function exchangeToken(
	deps: ExchangeDeps,
	address: string | undefined,
	body: unknown
): Promise<TokenResponse> {
	const request = parseTokenRequest(body);
	await reserve(deps.quota, RATE_RULES.exchange, 'all', deps.now());
	await reserve(deps.quota, RATE_RULES.exchangeAddress, address ?? 'unknown', deps.now());
	if (!(await deps.quota.reserve(`exchange-claim:${hashToken(request.githubToken)}`, 1))) {
		throw new ApiError(409, 'token-reused', 'This GitHub token was already exchanged');
	}
	const user = await deps.github.checkUserToken(request.githubToken);
	if (!user) {
		throw new ApiError(401, 'github-token-invalid', 'The GitHub token was not issued by this site');
	}

	let login: string;
	try {
		await reserve(deps.quota, RATE_RULES.exchangeAccount, user.id, deps.now());
		if (
			!request.revokeExisting &&
			(await deps.tokens.activeCount(user.id, deps.now())) >= MAX_ACTIVE_TOKENS
		) {
			throw tokenLimitError();
		}
		login = await requireMember(deps.github, user.id);
	} catch (error) {
		try {
			await deps.github.revokeUserToken(request.githubToken);
		} catch (revokeError) {
			deps.warn(`Could not revoke a refused GitHub token: ${(revokeError as Error).message}`);
		}
		throw error;
	}
	// A token this exchange cannot revoke is refused rather than left live beside a new submit token.
	await deps.github.revokeUserToken(request.githubToken);

	const token = generateToken();
	const now = deps.now();
	const record: TokenRecord = {
		id: hashToken(token),
		githubId: user.id,
		name: request.name,
		createdAt: now,
		expiresAt: now + TOKEN_LIFETIME_MS,
		revokedAt: null,
		lastUsedAt: null,
	};
	if (request.revokeExisting) {
		await deps.tokens.replaceAll(record, now);
	} else if (!(await deps.tokens.create(record, MAX_ACTIVE_TOKENS, now))) {
		throw tokenLimitError();
	}
	return { token, expiresAt: new Date(record.expiresAt).toISOString(), login, githubId: user.id };
}
