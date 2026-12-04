import type { Credentials } from './config.ts';
import {
	type ErrorResponse,
	ROUTES,
	type RunsQuery,
	type RunsResponse,
	type SubmitResponse,
	type WhoamiResponse,
} from './contract.ts';
import type { ResultDocument } from './result.ts';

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
	method: 'GET' | 'POST';
	authenticated: boolean;
	body?: unknown;
	fetch?: typeof fetch;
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
			// Only 307 and 308 keep the method and body; a POST is never replayed as anything else.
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
		return parsed as T;
	}
}

export function whoami(credentials: Credentials, doFetch?: typeof fetch): Promise<WhoamiResponse> {
	return request(credentials, ROUTES.whoami, {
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
		method: 'POST',
		authenticated: true,
		body: document,
		fetch: doFetch,
	});
}

export function listRuns(
	credentials: Credentials,
	query: RunsQuery,
	doFetch?: typeof fetch
): Promise<RunsResponse> {
	const params = new URLSearchParams({ login: query.login });
	if (query.profileHash) {
		params.set('profileHash', query.profileHash);
	}
	if (query.runtime) {
		params.set('runtime', query.runtime);
	}
	return request(credentials, `${ROUTES.runs}?${params}`, {
		method: 'GET',
		authenticated: false,
		fetch: doFetch,
	});
}
