import { ApiError, UpstreamError } from './errors.ts';
import { type BoundedResponse, type Fetch, fetchBounded, isRecord, parseJsonBody } from './http.ts';
import type { GithubAppCredentials } from './settings.ts';
import { sign } from 'node:crypto';

export const GITHUB_ORG = 'HarperFast';

const TIMEOUT_MS = 10_000;
const MAX_RESPONSE_BYTES = 256 * 1024;
const INSTALLATION_TOKEN_MARGIN_MS = 5 * 60_000;

export interface GithubUser {
	id: number;
	login: string;
}

export interface Membership {
	/** Undefined when GitHub no longer has the account. */
	login: string | undefined;
	member: boolean;
}

export interface GithubClient {
	/** Undefined when this App did not issue `token`. */
	checkUserToken(token: string): Promise<GithubUser | undefined>;
	revokeUserToken(token: string): Promise<void>;
	membership(githubId: number): Promise<Membership>;
}

/** An RS256 JWT authenticating as the GitHub App: backdated 60 s for clock drift, valid 9 minutes. */
export function mintAppJwt(clientId: string, privateKey: string, nowMs: number): string {
	const now = Math.floor(nowMs / 1000);
	const encode = (value: object) => Buffer.from(JSON.stringify(value)).toString('base64url');
	const unsigned = `${encode({ alg: 'RS256', typ: 'JWT' })}.${encode({ iat: now - 60, exp: now + 540, iss: clientId })}`;
	return `${unsigned}.${sign('sha256', Buffer.from(unsigned), privateKey).toString('base64url')}`;
}

interface CachedInstallationToken {
	token: string;
	expiresAt: number;
}

interface Installation {
	entry: Promise<CachedInstallationToken>;
	token: CachedInstallationToken;
}

// Per worker thread; a token minted on another thread is just minted again here.
const installationTokens = new Map<string, Promise<CachedInstallationToken>>();

/** GitHub refused the cached installation token before it expired, as when it is revoked early. */
class InstallationTokenRefused extends Error {}

export interface GithubClientOptions {
	apiUrl: URL;
	app: GithubAppCredentials;
	fetch?: Fetch;
	now?: () => number;
}

function isUser(value: unknown): value is GithubUser {
	return (
		isRecord(value) &&
		typeof value.id === 'number' &&
		Number.isSafeInteger(value.id) &&
		typeof value.login === 'string'
	);
}

export function createGithubClient(options: GithubClientOptions): GithubClient {
	const { apiUrl, app } = options;
	const now = options.now ?? Date.now;
	const basicAuth = `Basic ${Buffer.from(`${app.clientId}:${app.clientSecret}`).toString('base64')}`;
	const cacheKey = `${apiUrl.href}\n${app.clientId}\n${app.installationId}`;

	function call(
		method: string,
		path: string,
		authorization: string,
		body?: unknown
	): Promise<BoundedResponse> {
		const headers: Record<string, string> = {
			accept: 'application/vnd.github+json',
			authorization,
			'user-agent': 'rocksdb-js-bench-site',
			'x-github-api-version': '2022-11-28',
		};
		if (body !== undefined) {
			headers['content-type'] = 'application/json';
		}
		return fetchBounded(
			new URL(path, apiUrl),
			{ method, headers, body: body === undefined ? undefined : JSON.stringify(body) },
			{ timeoutMs: TIMEOUT_MS, maxBytes: MAX_RESPONSE_BYTES },
			options.fetch
		);
	}

	function unexpected(what: string, response: BoundedResponse): UpstreamError {
		return new UpstreamError(`GitHub ${what} returned HTTP ${response.status}`);
	}

	async function mintInstallationToken(): Promise<CachedInstallationToken> {
		let jwt: string;
		try {
			jwt = mintAppJwt(app.clientId, app.privateKey, now());
		} catch (error) {
			throw new ApiError(503, 'not-configured', 'The GitHub App private key is not usable', {
				cause: error,
			});
		}
		const response = await call(
			'POST',
			`app/installations/${app.installationId}/access_tokens`,
			`Bearer ${jwt}`
		);
		if (response.status !== 201) {
			throw unexpected('installation token', response);
		}
		const body = parseJsonBody(response, 'GitHub installation token');
		const expiresAt = isRecord(body) ? Date.parse(String(body.expires_at)) : NaN;
		if (!isRecord(body) || typeof body.token !== 'string' || !Number.isFinite(expiresAt)) {
			throw new UpstreamError('GitHub returned an unexpected installation token');
		}
		return { token: body.token, expiresAt };
	}

	/**
	 * One mint at a time per installation: every caller waiting on a mint shares its outcome, so a
	 * failed mint fails them together instead of each starting another one after it.
	 */
	async function installation(): Promise<Installation> {
		const cached = installationTokens.get(cacheKey);
		if (cached) {
			const token = await cached;
			if (token.expiresAt - INSTALLATION_TOKEN_MARGIN_MS > now()) {
				return { entry: cached, token };
			}
			if (installationTokens.get(cacheKey) !== cached) {
				return installation();
			}
		}
		const entry = mintInstallationToken();
		installationTokens.set(cacheKey, entry);
		entry.catch(() => evict(entry));
		return { entry, token: await entry };
	}

	function evict(entry: Promise<CachedInstallationToken>): void {
		if (installationTokens.get(cacheKey) === entry) {
			installationTokens.delete(cacheKey);
		}
	}

	async function lookupMembership(authorization: string, githubId: number): Promise<Membership> {
		const userResponse = await call('GET', `user/${githubId}`, authorization);
		if (userResponse.status === 401) {
			throw new InstallationTokenRefused();
		}
		if (userResponse.status === 404) {
			return { login: undefined, member: false };
		}
		if (userResponse.status !== 200) {
			throw unexpected('user lookup', userResponse);
		}
		const user = parseJsonBody(userResponse, 'GitHub user lookup');
		if (!isUser(user) || user.id !== githubId) {
			throw new UpstreamError('GitHub returned an unexpected user');
		}
		const membershipResponse = await call(
			'GET',
			`orgs/${GITHUB_ORG}/memberships/${encodeURIComponent(user.login)}`,
			authorization
		);
		if (membershipResponse.status === 401) {
			throw new InstallationTokenRefused();
		}
		if (membershipResponse.status === 404) {
			return { login: user.login, member: false };
		}
		if (membershipResponse.status !== 200) {
			throw unexpected('membership lookup', membershipResponse);
		}
		const membership = parseJsonBody(membershipResponse, 'GitHub membership lookup');
		if (!isRecord(membership) || typeof membership.state !== 'string') {
			throw new UpstreamError('GitHub returned an unexpected membership');
		}
		// The login can change hands between the two calls; the id cannot.
		const member =
			membership.state === 'active' && isUser(membership.user) && membership.user.id === githubId;
		return { login: user.login, member };
	}

	return {
		async checkUserToken(token) {
			const response = await call('POST', `applications/${app.clientId}/token`, basicAuth, {
				access_token: token,
			});
			// 404: not a token of this App (or not a token at all); 422: malformed.
			if (response.status === 404 || response.status === 422) {
				return undefined;
			}
			if (response.status !== 200) {
				throw unexpected('token check', response);
			}
			const body = parseJsonBody(response, 'GitHub token check');
			if (!isRecord(body) || !isUser(body.user)) {
				throw new UpstreamError('GitHub returned an unexpected token check');
			}
			if (isRecord(body.app) && body.app.client_id !== app.clientId) {
				return undefined;
			}
			return { id: body.user.id, login: body.user.login };
		},

		async revokeUserToken(token) {
			const response = await call('DELETE', `applications/${app.clientId}/token`, basicAuth, {
				access_token: token,
			});
			// 404: already revoked or expired, which is the outcome asked for.
			if (response.status !== 204 && response.status !== 404) {
				throw unexpected('token revocation', response);
			}
		},

		async membership(githubId) {
			const first = await installation();
			try {
				return await lookupMembership(`Bearer ${first.token.token}`, githubId);
			} catch (error) {
				if (!(error instanceof InstallationTokenRefused)) {
					throw error;
				}
			}
			evict(first.entry);
			const fresh = await installation();
			try {
				return await lookupMembership(`Bearer ${fresh.token.token}`, githubId);
			} catch (error) {
				if (error instanceof InstallationTokenRefused) {
					evict(fresh.entry);
					throw new UpstreamError('GitHub refused a newly minted installation token (HTTP 401)');
				}
				throw error;
			}
		},
	};
}
