import {
	activeToken,
	authenticateBearer,
	SUBMITTER_USERNAME,
	type TokenBearer,
	type TokenRecord,
} from '../lib/tokens.ts';
import { TOKEN_PREFIX } from '../shared/contract.ts';
import { tokenStore } from './store.ts';
import { credentialRejectionError, logger } from 'harper';

/**
 * Claims only this site's tokens; any other bearer token falls through to Harper. Not cacheable, so
 * a revoked token stops working on its next request. Every token is refused while `submitterReady`
 * reports the submitter user has another role or is inactive.
 */
export async function validateBearerToken(
	token: string,
	submitterReady: () => Promise<boolean>
): Promise<{ username: string; authExpiresAt: number; authCacheable: false } | null> {
	if (!token.startsWith(TOKEN_PREFIX)) {
		return null;
	}
	if (!(await submitterReady())) {
		throw credentialRejectionError('Submit tokens are disabled on this server', 503);
	}
	const record = await activeToken(tokenStore, token, Date.now());
	if (!record) {
		throw credentialRejectionError('Invalid, revoked or expired token', 401);
	}
	return {
		username: SUBMITTER_USERNAME,
		authExpiresAt: Math.floor(record.expiresAt / 1000),
		authCacheable: false,
	};
}

export function authenticate(
	context: TokenBearer,
	now: number,
	{ recordUse = true }: { recordUse?: boolean } = {}
): Promise<TokenRecord> {
	return authenticateBearer(tokenStore, context, now, {
		recordUse,
		onRecordError: (error) =>
			logger.debug?.(`Could not record a token's last use: ${(error as Error)?.message}`),
	});
}
