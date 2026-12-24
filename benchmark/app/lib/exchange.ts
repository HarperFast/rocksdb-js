import {
	MAX_TOKEN_NAME_LENGTH,
	TOKEN_LIMIT_CODE,
	type TokenRequest,
	type TokenResponse,
} from '../shared/contract.ts';
import { ApiError } from './errors.ts';
import type { GithubClient, GithubUser } from './github.ts';
import { isRecord } from './http.ts';
import { type CounterStore, RATE_RULES, reserve, reserveForAddress } from './rate-limit.ts';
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
	/** False, storing nothing, when the account already holds `limit` active tokens; atomic per account. */
	create(record: TokenRecord, limit: number, now: number): Promise<boolean>;
	/** Revokes every active token of the account and stores `record`, atomically with `create`. */
	replaceAll(record: TokenRecord, now: number): Promise<void>;
}

export interface ExchangeDeps {
	now: () => number;
	/** A key reserved with limit 1 is also a single-use claim. */
	quota: CounterStore;
	github: GithubClient;
	tokens: TokenStore;
	warn: (message: string) => void;
}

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
	if (!name || name.length > MAX_TOKEN_NAME_LENGTH || /[\u0000-\u001f\u007f]/.test(name)) {
		throw new ApiError(
			400,
			'invalid-request',
			`name must be 1 to ${MAX_TOKEN_NAME_LENGTH} printable characters`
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
 * The quotas are reserved and the GitHub token claimed before any GitHub call, so a flood or a replay
 * never reaches GitHub. The per-address quota comes first: an address past its own allowance must
 * not also spend the global one, or a single client could keep everyone else out. Unless GitHub
 * disowns the token, it is revoked whatever the outcome, and never stored or logged.
 */
export async function exchangeToken(
	deps: ExchangeDeps,
	address: string | undefined,
	body: unknown
): Promise<TokenResponse> {
	const request = parseTokenRequest(body);
	await reserveForAddress(deps.quota, RATE_RULES.exchangeAddress, address, deps.now());
	await reserve(deps.quota, RATE_RULES.exchange, 'all', deps.now());
	if (!(await deps.quota.reserve(`exchange-claim:${hashToken(request.githubToken)}`, 1))) {
		throw new ApiError(409, 'token-reused', 'This GitHub token was already exchanged');
	}
	let login: string;
	let user: GithubUser | undefined;
	let disowned = false;
	try {
		user = await deps.github.checkUserToken(request.githubToken);
		if (!user) {
			disowned = true;
			throw new ApiError(
				401,
				'github-token-invalid',
				'The GitHub token was not issued by this site'
			);
		}
		await reserve(deps.quota, RATE_RULES.exchangeAccount, user.id, deps.now());
		if (
			!request.revokeExisting &&
			(await deps.tokens.activeCount(user.id, deps.now())) >= MAX_ACTIVE_TOKENS
		) {
			throw tokenLimitError();
		}
		login = await requireMember(deps.github, user.id);
	} catch (error) {
		// The spent claim refuses this token from now on, so it is revoked even when verification
		// failed; GitHub revokes only a token this App issued, and one it disowned needs no call.
		if (!disowned) {
			try {
				await deps.github.revokeUserToken(request.githubToken);
			} catch (revokeError) {
				deps.warn(`Could not revoke a refused GitHub token: ${(revokeError as Error).message}`);
			}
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
