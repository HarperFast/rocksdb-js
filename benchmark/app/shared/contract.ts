/**
 * The results-server API, version 1. `benchmark/app/shared/contract.ts` is a synced copy
 * (`scripts/sync-app.ts`); a change here lands together with the server change in one PR.
 */
export const ROUTES = {
	/** GET, authenticated. */
	whoami: '/api/v1/whoami',
	/** POST a `ResultDocument`, authenticated. */
	runs: '/api/v1/runs',
	/** POST a `HideRequest`, authenticated; only the run's submitter may. `{runId}` is replaced. */
	runHidden: '/api/v1/runs/{runId}/hidden',
	/** GET, public: the newest matching run for each requested release. */
	status: '/api/v1/status',
	/** GET, public: the GitHub App's client id for the device flow. */
	githubAuth: '/api/v1/auth/github',
	/** POST a `TokenRequest`, public: exchanges a GitHub device-flow user token for a submit token. */
	tokens: '/api/v1/tokens',
	/** DELETE, authenticated: revokes the token the request carries. */
	currentToken: '/api/v1/tokens/current',
} as const;

/** Every submit token starts with this, so the server claims only its own bearer tokens. */
export const TOKEN_PREFIX = 'rjsb_';

/** The exact shape of a submit token: the prefix and 32 random bytes in base64url. */
export const TOKEN_PATTERN: RegExp = new RegExp(`^${TOKEN_PREFIX}[A-Za-z0-9_-]{43}$`);

/** The most releases one status request may name; a client asks in batches. */
export const MAX_STATUS_VERSIONS = 200;

/** `ErrorResponse.code` when a status answer would exceed the server's size budget; ask for fewer versions. */
export const RESPONSE_TOO_LARGE_CODE = 'response-too-large';

/** `ErrorResponse.code` when a status request would read too many runs; ask for fewer versions. */
export const TOO_MANY_RUNS_CODE = 'too-many-runs';

/** `ErrorResponse.code` when an exchange would exceed the account's active token cap. */
export const TOKEN_LIMIT_CODE = 'token-limit';

export interface WhoamiResponse {
	login: string;
	githubId: number;
	member: boolean;
	tokenExpiresAt: string | null;
}

export interface SubmitResponse {
	runId: string;
	/** The same user already submitted this exact document; nothing was stored. */
	duplicate: boolean;
}

export interface HideRequest {
	hidden: boolean;
}

export interface HideResponse {
	runId: string;
	hidden: boolean;
}

/** A GitHub App slug: what follows `github.com/apps/`. */
export const APP_SLUG: RegExp = /^[a-z0-9][a-z0-9-]{0,63}$/;

export interface GithubAuthResponse {
	clientId: string;
	/** The App's slug, which the CLI looks up on GitHub to name the App before authorizing it. */
	appSlug: string;
}

/** The longest token name the server accepts, after trimming. */
export const MAX_TOKEN_NAME_LENGTH = 100;

export interface TokenRequest {
	/** A user access token from the GitHub App's device flow. The server revokes it after use. */
	githubToken: string;
	/**
	 * A label for the token, such as the machine's host name: 1 to `MAX_TOKEN_NAME_LENGTH` printable
	 * characters.
	 */
	name: string;
	/**
	 * Revokes every token the account holds before issuing this one, which is how an account at the
	 * token cap recovers without the tokens themselves. The device-flow sign-in is the proof of
	 * identity.
	 */
	revokeExisting?: boolean;
}

export interface TokenResponse {
	token: string;
	expiresAt: string;
	login: string;
	githubId: number;
}

/** `GET status` query; `versions` is sent comma-separated. */
export interface StatusQuery {
	githubId: number;
	versions: string[];
	runtime: 'node' | 'bun';
	/** Unset matches every major version of the runtime. */
	runtimeMajor?: number;
	mode: 'essential' | 'full';
	/** Unset matches every machine profile. */
	profileHash?: string;
}

export interface RunSummary {
	runId: string;
	login: string;
	profileHash: string;
	rocksdbJsVersion: string;
	runtime: { name: 'node' | 'bun'; version: string };
	suite: { version: string; mode: 'essential' | 'full' };
	/** A skipped result carries the result document's reason, which tells a feature skip from a `skipIf`. */
	results: Array<
		| { id: string; workloadHash: string; status: 'ok' }
		| { id: string; workloadHash: string; status: 'skipped'; reason: string }
	>;
	submittedAt: string;
}

export interface StatusResponse {
	/** One entry per requested version, in request order; `run` is null when none matches. */
	releases: Array<{ version: string; run: RunSummary | null }>;
}

export interface ErrorResponse {
	error: string;
	code: string;
}
