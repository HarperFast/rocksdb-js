import { TOKEN_PREFIX } from '../shared/contract.ts';
import { createHash, randomBytes } from 'node:crypto';

export const TOKEN_LIFETIME_MS = 90 * 24 * 60 * 60 * 1000;
/** Unrevoked, unexpired tokens one GitHub account may hold at once. */
export const MAX_ACTIVE_TOKENS = 10;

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
