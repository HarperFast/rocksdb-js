import { APP_SLUG } from './contract.ts';
import { setTimeout as sleep } from 'node:timers/promises';

const DEVICE_CODE_URL = 'https://github.com/login/device/code';
const ACCESS_TOKEN_URL = 'https://github.com/login/oauth/access_token';
const API_URL = 'https://api.github.com/';
const DEVICE_GRANT_TYPE = 'urn:ietf:params:oauth:grant-type:device_code';
const REQUEST_TIMEOUT_MS = 30_000;
/** RFC 8628: a `slow_down` answer adds five seconds to the polling interval. */
const SLOW_DOWN_MS = 5_000;
const DEFAULT_INTERVAL_S = 5;
const MAX_BACKOFF_MS = 60_000;
const LOGIN = /^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$/;

export interface DeviceCode {
	userCode: string;
	verificationUri: string;
}

export interface DeviceFlowOptions {
	/** Shows the user the code to enter; called once, before polling starts. */
	onCode: (code: DeviceCode) => void;
	/** Called on the first of a run of failed polls; polling continues until the code expires. */
	onPollFailure?: (error: Error) => void;
	/** Called when a poll gets through after `onPollFailure`. */
	onPollRecovery?: () => void;
	fetch?: typeof fetch;
	delay?: (ms: number) => Promise<unknown>;
	now?: () => number;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isNonemptyString(value: unknown): value is string {
	return typeof value === 'string' && value.trim().length > 0;
}

function isPositiveNumber(value: unknown): value is number {
	return typeof value === 'number' && Number.isFinite(value) && value > 0;
}

/** A 4xx reply that is not an OAuth error; polling again cannot change it. */
class GithubRefusal extends Error {}

class GithubThrottled extends Error {
	retryAfterMs: number;
	constructor(message: string, retryAfterMs: number) {
		super(message);
		this.retryAfterMs = retryAfterMs;
	}
}

/** RFC 9110 §10.2.3: delay seconds or an HTTP-date; 0 when absent or unusable. */
function parseRetryAfter(value: string | null, nowMs: number): number {
	if (value === null) {
		return 0;
	}
	if (/^\d+$/.test(value.trim())) {
		return Number(value.trim()) * 1000;
	}
	const at = Date.parse(value);
	return Number.isFinite(at) ? Math.max(0, at - nowMs) : 0;
}

/** `x-ratelimit-reset` is the epoch second the quota refills; 0 when absent or unusable. */
function parseRateLimitReset(value: string | null, nowMs: number): number {
	const reset = Number(value);
	return value !== null && Number.isFinite(reset) && reset > 0
		? Math.max(0, reset * 1000 - nowMs)
		: 0;
}

/** GitHub answers device-flow errors with HTTP 200 and an `error` field, so both are returned. */
async function postForm(
	url: string,
	fields: Record<string, string>,
	doFetch: typeof fetch,
	now: () => number = Date.now
): Promise<Record<string, unknown>> {
	const response = await doFetch(url, {
		method: 'POST',
		headers: {
			accept: 'application/json',
			'content-type': 'application/x-www-form-urlencoded',
		},
		body: new URLSearchParams(fields).toString(),
		redirect: 'error',
		signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
	});
	// A 403 is a rate limit, not a refusal, when it says so: Retry-After or an exhausted quota.
	const rateLimited =
		response.status === 403 &&
		(response.headers.has('retry-after') || response.headers.get('x-ratelimit-remaining') === '0');
	if (response.status === 429 || response.status >= 500 || rateLimited) {
		await response.body?.cancel().catch(() => {});
		const message = `GitHub returned HTTP ${response.status} from ${url}`;
		const retryAfterMs =
			parseRetryAfter(response.headers.get('retry-after'), now()) ||
			parseRateLimitReset(response.headers.get('x-ratelimit-reset'), now());
		throw retryAfterMs > 0 ? new GithubThrottled(message, retryAfterMs) : new Error(message);
	}
	const Failure = response.status === 200 ? Error : GithubRefusal;
	let body: unknown;
	try {
		body = JSON.parse(await response.text());
	} catch {
		throw new Failure(`GitHub returned non-JSON (HTTP ${response.status}) from ${url}`);
	}
	// OAuth errors come with HTTP 200 or 400; any other status is not one, whatever its body says.
	if (
		!isRecord(body) ||
		(response.status !== 200 && !(response.status === 400 && typeof body.error === 'string'))
	) {
		throw new Failure(
			`GitHub returned an unexpected response (HTTP ${response.status}) from ${url}`
		);
	}
	return body;
}

function describeError(body: Record<string, unknown>): string {
	return isNonemptyString(body.error_description) ? body.error_description : String(body.error);
}

/**
 * Runs GitHub's device flow for the App `clientId` and returns the user access token. Polls at the
 * interval GitHub asks for until the user authorizes, denies, or the code expires. The token is
 * returned to the caller only; nothing here prints or stores it, and a refresh token is dropped.
 */
export async function deviceFlowToken(
	clientId: string,
	options: DeviceFlowOptions
): Promise<string> {
	const doFetch = options.fetch ?? fetch;
	const delay = options.delay ?? sleep;
	const now = options.now ?? Date.now;
	const code = await postForm(DEVICE_CODE_URL, { client_id: clientId }, doFetch);
	if (code.error !== undefined) {
		throw new Error(`GitHub refused to start the device flow: ${describeError(code)}`);
	}
	if (
		!isNonemptyString(code.device_code) ||
		!isNonemptyString(code.user_code) ||
		!isNonemptyString(code.verification_uri) ||
		!isPositiveNumber(code.expires_in)
	) {
		throw new Error('GitHub returned an invalid device code');
	}
	const deadline = now() + code.expires_in * 1000;
	let intervalMs = (isPositiveNumber(code.interval) ? code.interval : DEFAULT_INTERVAL_S) * 1000;
	let waitMs = intervalMs;
	options.onCode({ userCode: code.user_code, verificationUri: code.verification_uri });
	let failure: Error | undefined;
	let retryAfterMs = 0;
	const expired = () =>
		failure
			? new Error(`Could not reach GitHub before the code expired: ${failure.message}`, {
					cause: failure,
				})
			: new Error('The GitHub code expired before it was authorized; run setup again');
	for (;;) {
		const remainingMs = Math.max(0, deadline - now());
		// GitHub's retry floor holds even if the clock steps back, so one that outlasts the code ends it.
		if (retryAfterMs >= remainingMs && retryAfterMs > 0) {
			throw expired();
		}
		// A backed-off wait still leaves room for one more poll before the code expires.
		const backoffMs = Math.min(waitMs, Math.max(intervalMs, remainingMs - intervalMs));
		const wantedMs = Math.max(backoffMs, retryAfterMs);
		await delay(Math.min(wantedMs, remainingMs));
		retryAfterMs = 0;
		// Decided before the wait too, so a clock stepping back during it cannot buy another poll.
		if (wantedMs >= remainingMs || now() >= deadline) {
			throw expired();
		}
		let reply: Record<string, unknown>;
		try {
			reply = await postForm(
				ACCESS_TOKEN_URL,
				{ client_id: clientId, device_code: code.device_code, grant_type: DEVICE_GRANT_TYPE },
				doFetch,
				now
			);
		} catch (error) {
			if (error instanceof GithubRefusal) {
				throw error;
			}
			// RFC 8628 §3.5: a failed poll backs off rather than ending the flow, since the user may
			// already have entered the code.
			const first = !failure;
			failure = error instanceof Error ? error : new Error(String(error));
			if (first) {
				options.onPollFailure?.(failure);
			}
			if (error instanceof GithubThrottled) {
				retryAfterMs = error.retryAfterMs;
			}
			waitMs = Math.max(waitMs, Math.min(waitMs * 2, MAX_BACKOFF_MS));
			continue;
		}
		if (failure) {
			failure = undefined;
			options.onPollRecovery?.();
		}
		waitMs = intervalMs;
		if (reply.error === undefined && isNonemptyString(reply.access_token)) {
			return reply.access_token;
		}
		switch (reply.error) {
			case 'authorization_pending':
				break;
			case 'slow_down':
				intervalMs = Math.max(
					intervalMs + SLOW_DOWN_MS,
					isPositiveNumber(reply.interval) ? reply.interval * 1000 : 0
				);
				waitMs = intervalMs;
				break;
			case 'access_denied':
				throw new Error('Authorization was declined on GitHub');
			case 'expired_token':
				throw new Error('The GitHub code expired before it was authorized; run setup again');
			default:
				throw new Error(
					reply.error === undefined
						? 'GitHub returned no access token'
						: `GitHub device flow failed: ${describeError(reply)}`
				);
		}
	}
}

export interface GithubUser {
	login: string;
	id: number;
}

/** Reads GitHub's public API, which needs no token; `notFound` is the message for a 404. */
async function getPublic(
	path: string,
	what: string,
	notFound: string,
	doFetch: typeof fetch
): Promise<unknown> {
	const response = await doFetch(`${API_URL}${path}`, {
		headers: {
			accept: 'application/vnd.github+json',
			'user-agent': 'rocksdb-js-bench',
			'x-github-api-version': '2022-11-28',
		},
		redirect: 'error',
		signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
	});
	if (response.status === 404) {
		await response.body?.cancel();
		throw new Error(notFound);
	}
	if (
		response.status === 429 ||
		(response.status === 403 && response.headers.get('x-ratelimit-remaining') === '0')
	) {
		await response.body?.cancel();
		const reset = Number(response.headers.get('x-ratelimit-reset'));
		const after =
			Number.isFinite(reset) && reset > 0
				? ` after ${new Date(reset * 1000).toISOString()}`
				: ' later';
		throw new Error(`GitHub's rate limit for anonymous lookups is used up; try again${after}`);
	}
	if (!response.ok) {
		await response.body?.cancel();
		throw new Error(`Looking up ${what} failed: HTTP ${response.status}`);
	}
	return response.json().catch(() => undefined);
}

/** Resolves a login to its numeric id. */
export async function githubUser(
	login: string,
	doFetch: typeof fetch = fetch
): Promise<GithubUser> {
	if (!LOGIN.test(login)) {
		throw new Error(`Not a GitHub login: ${JSON.stringify(login)}`);
	}
	const body = await getPublic(
		`users/${encodeURIComponent(login)}`,
		`GitHub user ${login}`,
		`GitHub has no user ${login}`,
		doFetch
	);
	if (
		!isRecord(body) ||
		!isNonemptyString(body.login) ||
		!Number.isSafeInteger(body.id) ||
		(body.id as number) <= 0
	) {
		throw new Error(`GitHub returned an invalid user for ${login}`);
	}
	return { login: body.login, id: body.id as number };
}

export interface GithubApp {
	slug: string;
	name: string;
	clientId: string;
	owner: string | undefined;
	/** Permission name to access level, such as `members` to `read`. */
	permissions: Record<string, string>;
}

/** Reads a GitHub App's public description, so a user can see what they are about to authorize. */
export async function githubApp(slug: string, doFetch: typeof fetch = fetch): Promise<GithubApp> {
	if (!APP_SLUG.test(slug)) {
		throw new Error(`Not a GitHub App slug: ${JSON.stringify(slug)}`);
	}
	const body = await getPublic(
		`apps/${slug}`,
		`GitHub App ${slug}`,
		`GitHub has no public App ${slug}; a private App cannot be looked up without signing in`,
		doFetch
	);
	if (
		!isRecord(body) ||
		!isNonemptyString(body.name) ||
		!isNonemptyString(body.client_id) ||
		!isRecord(body.permissions)
	) {
		throw new Error(`GitHub returned an invalid App for ${slug}`);
	}
	const permissions: Record<string, string> = {};
	for (const [name, level] of Object.entries(body.permissions)) {
		if (typeof level === 'string') {
			permissions[name] = level;
		}
	}
	return {
		slug,
		name: body.name,
		clientId: body.client_id,
		owner:
			isRecord(body.owner) && isNonemptyString(body.owner.login) ? body.owner.login : undefined,
		permissions,
	};
}
