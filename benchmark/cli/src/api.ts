import type { Credentials } from './config.ts';
import {
	APP_SLUG,
	type ErrorResponse,
	type GithubAuthResponse,
	type HideRequest,
	type HideResponse,
	MAX_STATUS_VERSIONS,
	RESPONSE_TOO_LARGE_CODE,
	TOO_MANY_RUNS_CODE,
	ROUTES,
	type RunSummary,
	type StatusQuery,
	type StatusResponse,
	type SubmitResponse,
	TOKEN_PREFIX,
	type TokenRequest,
	type TokenResponse,
	type WhoamiResponse,
} from './contract.ts';
import type { ResultDocument } from './result.ts';
import { runMatches, STABLE_VERSION } from './rules.ts';

const REQUEST_TIMEOUT_MS = 30_000;
const MAX_REDIRECTS = 3;

export class ApiError extends Error {
	readonly status: number;
	readonly code: string | undefined;

	constructor(message: string, status: number, code?: string) {
		super(message);
		this.name = 'ApiError';
		this.status = status;
		this.code = code;
	}
}

interface RequestOptions {
	method: 'GET' | 'POST' | 'DELETE';
	authenticated: boolean;
	body?: unknown;
	fetch?: typeof fetch;
	validate?: (value: unknown) => boolean;
}

/**
 * Sends a request to the configured server. Redirects are followed only within the server's own
 * origin, so the token is never sent anywhere else.
 */
export async function request<T>(
	credentials: Credentials,
	path: string,
	options: RequestOptions
): Promise<T> {
	const doFetch = options.fetch ?? fetch;
	if (options.authenticated && !credentials.token) {
		throw new Error(
			credentials.tokenWithheld
				? `The saved token belongs to a different server than ${credentials.serverUrl.origin}; run \`rocksdb-js-bench setup\` for this server`
				: 'No token configured; run `rocksdb-js-bench setup`'
		);
	}
	const headers: Record<string, string> = { accept: 'application/json' };
	if (options.authenticated) {
		headers.authorization = `Bearer ${credentials.token}`;
	}
	if (options.body !== undefined) {
		headers['content-type'] = 'application/json';
	}
	const body = options.body === undefined ? undefined : JSON.stringify(options.body);

	let url = new URL(path, credentials.serverUrl);
	for (let redirects = 0; ; redirects++) {
		const response = await doFetch(url, {
			method: options.method,
			headers,
			body,
			redirect: 'manual',
			signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
		});
		if (response.status >= 300 && response.status < 400) {
			await response.body?.cancel();
			const location = response.headers.get('location');
			// Only 307 and 308 keep the method and body; a POST or DELETE is never replayed as anything else.
			const followable =
				options.method === 'GET'
					? [301, 302, 303, 307, 308].includes(response.status)
					: [307, 308].includes(response.status);
			if (!location || !followable || redirects >= MAX_REDIRECTS) {
				throw new ApiError(`Unfollowable redirect from ${url}`, response.status);
			}
			let next: URL;
			try {
				next = new URL(location, url);
			} catch {
				throw new ApiError(`Invalid redirect location from ${url}`, response.status);
			}
			if (next.origin !== credentials.serverUrl.origin) {
				throw new ApiError(
					`Refusing a redirect to another origin: ${next.origin}`,
					response.status
				);
			}
			url = next;
			continue;
		}
		const text = await response.text();
		let parsed: unknown;
		try {
			parsed = text ? JSON.parse(text) : undefined;
		} catch {
			throw new ApiError(`Server returned non-JSON (HTTP ${response.status})`, response.status);
		}
		if (!response.ok) {
			const error = parsed as Partial<ErrorResponse> | undefined;
			throw new ApiError(error?.error ?? `HTTP ${response.status}`, response.status, error?.code);
		}
		if (options.validate && !options.validate(parsed)) {
			throw new ApiError(
				`Server returned an invalid success response for ${path}`,
				response.status
			);
		}
		return parsed as T;
	}
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isNonemptyString(value: unknown): value is string {
	return typeof value === 'string' && value.trim().length > 0;
}

function isRunSummary(value: unknown): value is RunSummary {
	return (
		isRecord(value) &&
		isNonemptyString(value.runId) &&
		isNonemptyString(value.login) &&
		isNonemptyString(value.profileHash) &&
		isNonemptyString(value.rocksdbJsVersion) &&
		isRecord(value.runtime) &&
		(value.runtime.name === 'node' || value.runtime.name === 'bun') &&
		isNonemptyString(value.runtime.version) &&
		isRecord(value.suite) &&
		isNonemptyString(value.suite.version) &&
		(value.suite.mode === 'essential' || value.suite.mode === 'full') &&
		isNonemptyString(value.submittedAt) &&
		Number.isFinite(Date.parse(value.submittedAt)) &&
		Array.isArray(value.results) &&
		value.results.every(
			(result) =>
				isRecord(result) &&
				isNonemptyString(result.id) &&
				isNonemptyString(result.workloadHash) &&
				(result.status === 'ok' || (result.status === 'skipped' && isNonemptyString(result.reason)))
		)
	);
}

export function whoami(credentials: Credentials, doFetch?: typeof fetch): Promise<WhoamiResponse> {
	return request(credentials, ROUTES.whoami, {
		validate: (value) =>
			isRecord(value) &&
			isNonemptyString(value.login) &&
			typeof value.githubId === 'number' &&
			Number.isSafeInteger(value.githubId) &&
			value.githubId > 0 &&
			typeof value.member === 'boolean' &&
			(value.tokenExpiresAt === null ||
				(isNonemptyString(value.tokenExpiresAt) &&
					Number.isFinite(Date.parse(value.tokenExpiresAt)))),
		method: 'GET',
		authenticated: true,
		fetch: doFetch,
	});
}

export function submitResult(
	credentials: Credentials,
	document: ResultDocument,
	doFetch?: typeof fetch
): Promise<SubmitResponse> {
	return request(credentials, ROUTES.runs, {
		validate: (value) =>
			isRecord(value) && isNonemptyString(value.runId) && typeof value.duplicate === 'boolean',
		method: 'POST',
		authenticated: true,
		body: document,
		fetch: doFetch,
	});
}

/**
 * The newest matching run for each of `query.versions`, asking for each release once (the server
 * refuses repeats) in batches it accepts. Each answer must name the requested versions in order and
 * carry only runs that match the query, since `status` treats a release without one as missing and
 * `run --missing` re-runs it.
 */
export async function runStatus(
	credentials: Credentials,
	query: StatusQuery,
	doFetch?: typeof fetch
): Promise<StatusResponse> {
	for (const version of query.versions) {
		if (!STABLE_VERSION.test(version)) {
			throw new Error(`Not a stable release version: ${JSON.stringify(version)}`);
		}
	}
	const runtime = { name: query.runtime, major: query.runtimeMajor };
	const unique = [...new Set(query.versions)];
	const runs = new Map<string, RunSummary | null>();
	const fetchBatch = async (versions: string[]): Promise<void> => {
		const params = new URLSearchParams({
			githubId: String(query.githubId),
			versions: versions.join(','),
			runtime: query.runtime,
			mode: query.mode,
		});
		if (query.runtimeMajor !== undefined) {
			params.set('runtimeMajor', String(query.runtimeMajor));
		}
		if (query.profileHash !== undefined) {
			params.set('profileHash', query.profileHash);
		}
		let batch: StatusResponse;
		try {
			batch = await request<StatusResponse>(credentials, `${ROUTES.status}?${params}`, {
				validate: (value) =>
					isRecord(value) &&
					Array.isArray(value.releases) &&
					value.releases.length === versions.length &&
					value.releases.every(
						(entry, index) =>
							isRecord(entry) &&
							entry.version === versions[index] &&
							(entry.run === null ||
								(isRunSummary(entry.run) &&
									runMatches(entry.run, versions[index], query.mode, runtime) &&
									(query.profileHash === undefined || entry.run.profileHash === query.profileHash)))
					),
				method: 'GET',
				authenticated: false,
				fetch: doFetch,
			});
		} catch (error) {
			if (
				error instanceof ApiError &&
				(error.code === RESPONSE_TOO_LARGE_CODE || error.code === TOO_MANY_RUNS_CODE) &&
				versions.length > 1
			) {
				const half = Math.ceil(versions.length / 2);
				await fetchBatch(versions.slice(0, half));
				await fetchBatch(versions.slice(half));
				return;
			}
			throw error;
		}
		for (const { version, run } of batch.releases) {
			runs.set(version, run);
		}
	};
	for (let start = 0; start < unique.length; start += MAX_STATUS_VERSIONS) {
		await fetchBatch(unique.slice(start, start + MAX_STATUS_VERSIONS));
	}
	return {
		releases: query.versions.map((version) => ({ version, run: runs.get(version) ?? null })),
	};
}

export function githubAuth(
	credentials: Credentials,
	doFetch?: typeof fetch
): Promise<GithubAuthResponse> {
	return request(credentials, ROUTES.githubAuth, {
		validate: (value) =>
			isRecord(value) &&
			typeof value.clientId === 'string' &&
			/^[A-Za-z0-9._-]{1,128}$/.test(value.clientId) &&
			typeof value.appSlug === 'string' &&
			APP_SLUG.test(value.appSlug),
		method: 'GET',
		authenticated: false,
		fetch: doFetch,
	});
}

/** Exchanges a GitHub device-flow user token for a submit token. */
export function createToken(
	credentials: Credentials,
	body: TokenRequest,
	doFetch?: typeof fetch
): Promise<TokenResponse> {
	return request(credentials, ROUTES.tokens, {
		validate: (value) =>
			isRecord(value) &&
			typeof value.token === 'string' &&
			value.token.startsWith(TOKEN_PREFIX) &&
			value.token.length > TOKEN_PREFIX.length &&
			isNonemptyString(value.expiresAt) &&
			Number.isFinite(Date.parse(value.expiresAt)) &&
			isNonemptyString(value.login) &&
			Number.isSafeInteger(value.githubId) &&
			(value.githubId as number) > 0,
		method: 'POST',
		authenticated: false,
		body,
		fetch: doFetch,
	});
}

/** Revokes the token `credentials` carries. */
export async function revokeToken(credentials: Credentials, doFetch?: typeof fetch): Promise<void> {
	await request(credentials, ROUTES.currentToken, {
		method: 'DELETE',
		authenticated: true,
		fetch: doFetch,
	});
}

/** Only the run's submitter may hide or unhide it; a hidden run leaves every status answer. */
export function hideRun(
	credentials: Credentials,
	runId: string,
	hidden: boolean,
	doFetch?: typeof fetch
): Promise<HideResponse> {
	const body: HideRequest = { hidden };
	return request(credentials, ROUTES.runHidden.replace('{runId}', encodeURIComponent(runId)), {
		validate: (value) => isRecord(value) && value.runId === runId && value.hidden === hidden,
		method: 'POST',
		authenticated: true,
		body,
		fetch: doFetch,
	});
}
