import { ApiError } from '../lib/errors.ts';
import {
	bearerToken,
	hashToken,
	isActive,
	isSubmitToken,
	type TokenRecord,
} from '../lib/tokens.ts';
import { TOKEN_PREFIX } from '../shared/contract.ts';
import type { RequestContext } from './http.ts';
import { tokenStore } from './store.ts';
import { credentialRejectionError } from 'harper';

/** The Harper user every submit token authenticates as; its role grants nothing. */
export const SUBMITTER_USERNAME = 'bench_submitter';

async function activeToken(token: string, now: number): Promise<TokenRecord | undefined> {
	if (!isSubmitToken(token)) {
		return undefined;
	}
	const record = await tokenStore.get(hashToken(token));
	return record && isActive(record, now) ? record : undefined;
}

/**
 * Claims only this site's tokens; any other bearer token falls through to Harper. Not cacheable, so
 * a revoked token stops working on its next request.
 */
export async function validateBearerToken(
	token: string
): Promise<{ username: string; authExpiresAt: number; authCacheable: false } | null> {
	if (!token.startsWith(TOKEN_PREFIX)) {
		return null;
	}
	const record = await activeToken(token, Date.now());
	if (!record) {
		throw credentialRejectionError('Invalid, revoked or expired token', 401);
	}
	return {
		username: SUBMITTER_USERNAME,
		authExpiresAt: Math.floor(record.expiresAt / 1000),
		authCacheable: false,
	};
}

/**
 * The token a request carries. `context.user` only proves the validator claimed the request, so the
 * GitHub id comes from re-reading the token itself.
 */
export async function authenticate(context: RequestContext, now: number): Promise<TokenRecord> {
	const token = bearerToken(context.headers.get('authorization'));
	const record =
		context.user?.username === SUBMITTER_USERNAME && token
			? await activeToken(token, now)
			: undefined;
	if (!record) {
		throw new ApiError(401, 'unauthorized', 'A valid submit token is required');
	}
	await tokenStore.touch(record.id, now);
	return record;
}
