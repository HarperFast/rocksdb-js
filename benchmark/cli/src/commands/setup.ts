import { ApiError, createToken, githubAuth, revokeToken, whoami } from '../api.ts';
import {
	type Credentials,
	DEFAULT_GITHUB_CLIENT_ID,
	DEFAULT_SERVER_URL,
	type Paths,
	resolveCredentials,
	saveCredentials,
	savedToken,
	TOKEN_KEY,
} from '../config.ts';
import { MAX_TOKEN_NAME_LENGTH, TOKEN_LIMIT_CODE, type TokenResponse } from '../contract.ts';
import { deviceFlowToken, githubApp } from '../github.ts';
import { constants as osConstants, hostname } from 'node:os';
import { createInterface } from 'node:readline/promises';

// A signal's default exit would skip restoring the terminal, leaving it without echo.
const PROMPT_SIGNALS = ['SIGHUP', 'SIGINT', 'SIGTERM'] as const;

// Innermost last: what a nested prompt changed is undone before what its caller changed.
const signalCleanups: Array<() => void> = [];

function exitForSignal(signal: NodeJS.Signals): void {
	for (const cleanup of signalCleanups.toReversed()) {
		cleanup();
	}
	console.error('\nCancelled.');
	process.exit(128 + (osConstants.signals[signal] ?? 0));
}

/**
 * Runs `work`, exiting with the signal's status if one arrives first, after `cleanup` and those of
 * any enclosing calls have run. Nested calls share one handler, so none exits before an inner
 * cleanup has restored the terminal.
 */
async function exitOnSignal<T>(work: () => Promise<T>, cleanup: () => void = () => {}): Promise<T> {
	if (signalCleanups.length === 0) {
		for (const signal of PROMPT_SIGNALS) {
			process.on(signal, exitForSignal);
		}
	}
	signalCleanups.push(cleanup);
	try {
		return await work();
	} finally {
		signalCleanups.splice(signalCleanups.lastIndexOf(cleanup), 1);
		if (signalCleanups.length === 0) {
			for (const signal of PROMPT_SIGNALS) {
				process.off(signal, exitForSignal);
			}
		}
	}
}

async function readStdin(): Promise<string> {
	let text = '';
	for await (const chunk of process.stdin) {
		text += chunk;
	}
	return text;
}

interface PromptStreams {
	input: NodeJS.ReadableStream;
	output: NodeJS.WritableStream;
}

export async function confirm(
	question: string,
	streams: PromptStreams = { input: process.stdin, output: process.stdout }
): Promise<boolean> {
	const rl = createInterface(streams);
	// A hung-up terminal reports an `error` (also from the mode change on close) and never answers.
	// Input that ends closes readline without one and also leaves the question pending; it declines.
	const hangUp = new AbortController();
	const ended = new Error('Input ended');
	rl.on('error', (error) => hangUp.abort(error));
	rl.on('close', () => hangUp.abort(ended));
	// In raw mode Ctrl-C reaches readline as a keypress, which would otherwise close it as ended input.
	rl.on('SIGINT', () => exitForSignal('SIGINT'));
	try {
		// Readline puts a terminal in raw mode; closing it is what restores the terminal. The abort
		// comes first so the signal is reported as a cancellation, not as the input ending.
		const answer = await exitOnSignal(
			() =>
				rl.question(question, { signal: hangUp.signal }).catch((error) => {
					if (hangUp.signal.reason === ended) {
						return '';
					}
					throw new Error('Cancelled', { cause: error });
				}),
			() => {
				hangUp.abort();
				rl.close();
			}
		);
		return /^y(es)?$/i.test(answer.trim());
	} finally {
		rl.close();
	}
}

function credentialsFor(serverUrl: URL, token: string | undefined): Credentials {
	return { serverUrl, token, tokenWithheld: false, tokenFromEnv: false };
}

interface ClientIdDefaults {
	serverUrl: string | undefined;
	clientId: string | undefined;
}

/**
 * The GitHub App to authorize: pinned for the default server, otherwise named by the server itself,
 * which then also gives the App's slug.
 */
export async function resolveClientId(
	serverUrl: URL,
	doFetch?: typeof fetch,
	defaults: ClientIdDefaults = { serverUrl: DEFAULT_SERVER_URL, clientId: DEFAULT_GITHUB_CLIENT_ID }
): Promise<
	{ clientId: string; pinned: true } | { clientId: string; pinned: false; appSlug: string }
> {
	if (
		defaults.serverUrl &&
		defaults.clientId &&
		new URL(defaults.serverUrl).origin === serverUrl.origin
	) {
		return { clientId: defaults.clientId, pinned: true };
	}
	const { clientId, appSlug } = await githubAuth(credentialsFor(serverUrl, undefined), doFetch);
	return { clientId, pinned: false, appSlug };
}

/** `members: read` reads as "read members". */
function describePermissions(permissions: Record<string, string>): string {
	const granted = Object.entries(permissions).map(
		([name, level]) => `${level} ${name.replaceAll('_', ' ')}`
	);
	return granted.length > 0 ? granted.join(', ') : 'nothing';
}

interface DeviceFlowDependencies {
	fetch?: typeof fetch;
	delay?: (ms: number) => Promise<unknown>;
	now?: () => number;
	defaults?: ClientIdDefaults;
	interactive?: boolean;
	confirm?: (question: string) => Promise<boolean>;
}

/** The user declined, or could not be asked, to authorize a GitHub App another server chose. */
export class AuthorizationDeclined extends Error {
	constructor(message: string) {
		super(message);
		this.name = 'AuthorizationDeclined';
	}
}

/**
 * Authorizes the GitHub App through the device flow and exchanges the GitHub token for a submit
 * token. The GitHub token goes only to the server, which revokes it; it is never printed or saved.
 * `revokeExisting` has the server revoke every token the account holds, on every machine. An App a
 * non-default server chose is authorized only after an explicit yes on a terminal.
 */
export async function obtainToken(
	serverUrl: URL,
	dependencies: DeviceFlowDependencies = {},
	revokeExisting = false
): Promise<TokenResponse> {
	const resolved = await resolveClientId(serverUrl, dependencies.fetch, dependencies.defaults);
	const { clientId } = resolved;
	if (!resolved.pinned) {
		// The name comes from GitHub, not from the server, which could claim any name.
		const app = await githubApp(resolved.appSlug, dependencies.fetch);
		if (app.clientId !== clientId) {
			throw new Error(
				`${serverUrl.origin} named the GitHub App ${app.slug}, but gave a client id that is not that App's`
			);
		}
		const owner = app.owner ? `, owned by ${app.owner}` : '';
		console.warn(
			[
				`Warning: ${serverUrl.origin} is not the default results server. It asks you to authorize:`,
				'',
				`  ${app.name}${owner} (https://github.com/apps/${app.slug})`,
				`  It can ${describePermissions(app.permissions)}.`,
				'',
				'That server receives the GitHub sign-in, and can use it as you with that App. Authorize',
				'it only if you trust the server; check ROCKSDB_JS_BENCH_URL if you did not expect it.',
				'',
			].join('\n')
		);
		if (!(dependencies.interactive ?? Boolean(process.stdin.isTTY))) {
			throw new AuthorizationDeclined(
				`Refusing to authorize an App ${serverUrl.origin} chose without a terminal to confirm it.`
			);
		}
		if (!(await (dependencies.confirm ?? confirm)(`Authorize "${app.name}"? [y/N] `))) {
			throw new AuthorizationDeclined('Not authorized; no token was saved.');
		}
	}
	const githubToken = await deviceFlowToken(clientId, {
		fetch: dependencies.fetch,
		delay: dependencies.delay,
		now: dependencies.now,
		onCode: ({ userCode, verificationUri }) => {
			console.log(
				[
					'To submit benchmarks you need a token (HarperFast org members only).',
					`Open ${verificationUri} and enter the code: ${userCode}`,
					'Waiting for you to authorize on GitHub (Ctrl-C to cancel)...',
				].join('\n')
			);
		},
		onPollFailure: (error) => {
			console.error(`Could not reach GitHub (${error.message}); still waiting...`);
		},
		onPollRecovery: () => {
			console.error('Reached GitHub again.');
		},
	});
	return createToken(
		credentialsFor(serverUrl, undefined),
		{ githubToken, name: tokenName(hostname()), revokeExisting },
		dependencies.fetch
	);
}

/** This machine's name, fitted to what the server accepts as a token name. */
export function tokenName(host: string): string {
	const name = host
		// oxlint-disable-next-line no-control-regex
		.replace(/[\u0000-\u001f\u007f]/g, '')
		.trim()
		.slice(0, MAX_TOKEN_NAME_LENGTH)
		.trim();
	return name || 'unknown';
}

/**
 * Saves a token the exchange just issued. The exchange already proved membership, and the server may
 * have revoked every other token in issuing it, so the token is saved before anything else can fail.
 * The token it replaced is revoked only once `whoami` accepts the new one; until then both stay
 * valid, and a refused new token fails the command. After `revokedAll` the replaced token is still
 * revoked, since it may belong to another account, but never restored, since it may not.
 */
export async function installIssuedToken(
	paths: Paths,
	serverUrl: URL,
	issued: TokenResponse,
	replaced: string | undefined,
	doFetch?: typeof fetch,
	revokedAll: boolean = false
): Promise<number> {
	saveCredentials(paths, issued.token, serverUrl.href);
	console.log(`Saved the token for ${issued.login} to ${paths.configFile}`);
	let identity;
	try {
		identity = await whoami(credentialsFor(serverUrl, issued.token), doFetch);
	} catch (error) {
		const refused = error instanceof ApiError && error.status === 401;
		const restore = refused && !revokedAll && replaced !== undefined && replaced !== issued.token;
		if (restore) {
			// The refused token is useless where it is saved; the replaced one still works.
			saveCredentials(paths, replaced, serverUrl.href);
		}
		console.warn(
			restore
				? `The server refused the new token (${(error as Error).message}); the previous token is saved again.`
				: refused
					? `The server refused the new token (${(error as Error).message}); it is saved, and \`rocksdb-js-bench whoami\` checks it again.`
					: `Warning: could not confirm the new token with the server (${(error as Error).message}); it is saved, and \`rocksdb-js-bench whoami\` checks it later.`
		);
		if (!refused && !revokedAll && replaced && replaced !== issued.token) {
			console.warn(
				'The token it replaced was not revoked: both stay valid until they expire. Run `rocksdb-js-bench setup` again if the new one keeps failing.'
			);
		}
		if (revokedAll) {
			// The user asked for every token gone; the replaced one may be another account's.
			await retire(serverUrl, issued.token, replaced, doFetch);
		} else {
			warnEnvironmentToken();
		}
		return refused ? 1 : 0;
	}
	if (!identity.member) {
		console.warn(
			`Warning: the server no longer reports ${identity.login} as a HarperFast member; submissions will be refused.`
		);
	}
	await retire(serverUrl, issued.token, replaced, doFetch);
	return 0;
}

/**
 * For a token read from stdin, which carries no proof of membership: checked with the server before
 * it is saved.
 */
export async function installToken(
	paths: Paths,
	serverUrl: URL,
	token: string,
	replaced: string | undefined,
	doFetch?: typeof fetch
): Promise<number> {
	let identity;
	try {
		identity = await whoami(credentialsFor(serverUrl, token), doFetch);
	} catch (error) {
		console.error(`The server rejected the token: ${(error as Error).message}`);
		return 1;
	}
	if (!identity.member) {
		console.error(`${identity.login} is not a HarperFast member; the token was not saved.`);
		return 1;
	}
	saveCredentials(paths, token, serverUrl.href);
	console.log(`Saved the token for ${identity.login} to ${paths.configFile}`);
	await retire(serverUrl, token, replaced, doFetch);
	return 0;
}

/**
 * Revokes `replaced`, the token `token` replaces for this server. Another machine's token is never
 * touched, and a failed revocation only warns: the new token is already saved and the old one
 * expires on its own.
 */
async function retire(
	serverUrl: URL,
	token: string,
	replaced: string | undefined,
	doFetch: typeof fetch | undefined
): Promise<void> {
	if (replaced && replaced !== token) {
		try {
			await revokeToken(credentialsFor(serverUrl, replaced), doFetch);
			console.log('Revoked the token it replaced.');
		} catch (error) {
			// 401: the replaced token was already revoked or expired.
			if (!(error instanceof ApiError && error.status === 401)) {
				console.warn(
					`Warning: could not revoke the replaced token (${(error as Error).message}); it stays valid until it expires.`
				);
			}
		}
	}
	warnEnvironmentToken();
}

function warnEnvironmentToken(): void {
	if (process.env[TOKEN_KEY]) {
		console.warn(`Warning: ${TOKEN_KEY} is set in your environment and overrides the saved token.`);
	}
}

export interface SetupOptions {
	/** Revoke every token the account holds, on every machine, when issuing the new one. */
	revokeAll: boolean;
}

type SetupDependencies = DeviceFlowDependencies;

/**
 * On a terminal, runs GitHub's device flow; otherwise reads a submit token from stdin, for scripts.
 */
export async function setupCommand(
	paths: Paths,
	options: SetupOptions,
	dependencies: SetupDependencies = {}
): Promise<number> {
	const { serverUrl } = resolveCredentials(paths);
	const interactive = dependencies.interactive ?? Boolean(process.stdin.isTTY);
	if (options.revokeAll && !interactive) {
		console.error('--revoke-all needs a terminal: it signs in on GitHub to prove who you are.');
		return 1;
	}
	const replaced = savedToken(paths, serverUrl);

	if (replaced) {
		let owner = 'an unknown or revoked account';
		try {
			owner = (await whoami(credentialsFor(serverUrl, replaced), dependencies.fetch)).login;
		} catch (error) {
			if (!(error instanceof ApiError)) {
				throw error;
			}
		}
		console.log(`A token for ${owner} is already saved for ${serverUrl.origin}.`);
		if (interactive && !(await (dependencies.confirm ?? confirm)('Replace it? [y/N] '))) {
			return 0;
		}
	}

	if (interactive) {
		if (options.revokeAll) {
			console.log(
				'--revoke-all: every token for your account will be revoked, signing out every machine.'
			);
		}
		let issued: TokenResponse;
		try {
			issued = await exitOnSignal(() =>
				obtainToken(serverUrl, { ...dependencies, interactive }, options.revokeAll)
			);
		} catch (error) {
			if (error instanceof AuthorizationDeclined) {
				console.error(error.message);
			} else if (error instanceof ApiError && error.code === TOKEN_LIMIT_CODE) {
				console.error(
					[
						'Could not get a token: your account already holds as many tokens as it may.',
						'Run `rocksdb-js-bench setup --revoke-all` to revoke them all and get a new one;',
						'that signs out every machine using one of them.',
					].join('\n')
				);
			} else {
				console.error(`Could not get a token: ${(error as Error).message}`);
			}
			return 1;
		}
		return installIssuedToken(
			paths,
			serverUrl,
			issued,
			replaced,
			dependencies.fetch,
			options.revokeAll
		);
	}
	const token = (await readStdin()).trim();
	if (!token) {
		console.error('No token on stdin.');
		return 1;
	}
	return installToken(paths, serverUrl, token, replaced, dependencies.fetch);
}
