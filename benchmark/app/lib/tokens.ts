import { TOKEN_PREFIX } from '../shared/contract.ts';
import { ApiError } from './errors.ts';
import { createHash, randomBytes } from 'node:crypto';

export const TOKEN_LIFETIME_MS = 90 * 24 * 60 * 60 * 1000;
/** Unrevoked, unexpired tokens one GitHub account may hold at once. */
export const MAX_ACTIVE_TOKENS = 10;
/** The Harper user every submit token authenticates as; its role grants nothing. */
export const SUBMITTER_USERNAME = 'bench_submitter';
/** How stale `lastUsedAt` may be before a request writes it again. */
export const LAST_USE_INTERVAL_MS = 60 * 60 * 1000;

const TOKEN_PATTERN = new RegExp(`^${TOKEN_PREFIX}[A-Za-z0-9_-]{43}$`);

export interface TokenRecord {
	/** SHA-256 of the token; the token itself is never stored. */
	id: string;
	githubId: number;
	name: string;
	createdAt: number;
	expiresAt: number;
	revokedAt?: number | null;
	lastUsedAt?: number | null;
}

export interface TokenLookup {
	get(id: string): Promise<TokenRecord | undefined>;
	touch(id: string, now: number): Promise<void>;
}

export interface TokenBearer {
	user?: { username?: string };
	headers: { get(name: string): string | null | undefined };
}

export interface AuthenticateOptions {
	/** False for a request that must work while writes fail, such as revoking the token. */
	recordUse: boolean;
	onRecordError: (error: unknown) => void;
}

export function generateToken(): string {
	return `${TOKEN_PREFIX}${randomBytes(32).toString('base64url')}`;
}

export function isSubmitToken(token: string): boolean {
	return TOKEN_PATTERN.test(token);
}

export function hashToken(token: string): string {
	return createHash('sha256').update(token).digest('hex');
}

/** The credential of an `Authorization: Bearer` header, or undefined for any other header. */
export function bearerToken(header: string | null | undefined): string | undefined {
	const match = header ? /^Bearer +(\S+)\s*$/i.exec(header) : null;
	return match?.[1];
}

export function isActive(
	token: Pick<TokenRecord, 'expiresAt' | 'revokedAt'>,
	now: number
): boolean {
	return token.revokedAt == null && token.expiresAt > now;
}

export async function activeToken(
	tokens: Pick<TokenLookup, 'get'>,
	token: string,
	now: number
): Promise<TokenRecord | undefined> {
	if (!isSubmitToken(token)) {
		return undefined;
	}
	const record = await tokens.get(hashToken(token));
	return record && isActive(record, now) ? record : undefined;
}

/**
 * The token a request carries. `request.user` only proves the bearer validator claimed the request,
 * so the GitHub id comes from re-reading the token. Nothing decides anything by `lastUsedAt`, so
 * recording it never delays or fails the request, and it is written at most once an interval.
 */
export async function authenticateBearer(
	tokens: TokenLookup,
	request: TokenBearer,
	now: number,
	options: AuthenticateOptions
): Promise<TokenRecord> {
	const token = bearerToken(request.headers.get('authorization'));
	const record =
		request.user?.username === SUBMITTER_USERNAME && token
			? await activeToken(tokens, token, now)
			: undefined;
	if (!record) {
		throw new ApiError(401, 'unauthorized', 'A valid submit token is required');
	}
	if (
		options.recordUse &&
		(record.lastUsedAt == null || now - record.lastUsedAt > LAST_USE_INTERVAL_MS)
	) {
		Promise.resolve()
			.then(() => tokens.touch(record.id, now))
			.catch(options.onRecordError);
	}
	return record;
}
