import { writeFileAtomic } from './fs.ts';
import { mkdirSync, readFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export const TOKEN_KEY = 'ROCKSDB_JS_BENCH_TOKEN';
export const URL_KEY = 'ROCKSDB_JS_BENCH_URL';

/**
 * The results site. Unset until it is deployed; `ROCKSDB_JS_BENCH_URL` supplies it meanwhile. The
 * publish workflow refuses to publish unless this is an `https:` URL and `DEFAULT_GITHUB_CLIENT_ID`
 * is the App this server names.
 */
export const DEFAULT_SERVER_URL: string | undefined = undefined;

/**
 * The client id of the GitHub App `setup` authorizes for `DEFAULT_SERVER_URL`. Pinned, so the
 * default server cannot steer the device flow to another App; any other server supplies its own.
 */
export const DEFAULT_GITHUB_CLIENT_ID: string | undefined = undefined;

export interface Paths {
	configDir: string;
	configFile: string;
	cacheDir: string;
	installsDir: string;
	dataDir: string;
}

/** An empty variable counts as unset, as XDG specifies; otherwise files would land in the current directory. */
export function resolvePaths(
	env: NodeJS.ProcessEnv = process.env,
	platform: NodeJS.Platform = process.platform,
	home: string = os.homedir()
): Paths {
	// The platform's own separators, so the result does not depend on the host running a test.
	const { join } = platform === 'win32' ? path.win32 : path.posix;
	const configBase =
		platform === 'win32'
			? env.APPDATA || join(home, 'AppData', 'Roaming')
			: env.XDG_CONFIG_HOME || join(home, '.config');
	const cacheBase =
		platform === 'win32'
			? env.LOCALAPPDATA || join(home, 'AppData', 'Local')
			: env.XDG_CACHE_HOME || join(home, '.cache');
	const configDir = join(configBase, 'rocksdb-js-bench');
	const cacheDir = join(cacheBase, 'rocksdb-js-bench');
	return {
		configDir,
		configFile: join(configDir, '.env'),
		cacheDir,
		installsDir: join(cacheDir, 'installs'),
		dataDir: env.ROCKSDB_JS_BENCH_DATA_DIR || join(cacheDir, 'data'),
	};
}

/** `KEY=VALUE` lines; blank lines and `#` comments are skipped and one pair of matching quotes is removed. */
export function parseEnvFile(text: string): Record<string, string> {
	const values: Record<string, string> = {};
	for (const line of text.split(/\r?\n/)) {
		const match = /^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$/.exec(line);
		if (!match || line.trimStart().startsWith('#')) {
			continue;
		}
		let value = match[2];
		if (value.length >= 2 && (value[0] === '"' || value[0] === "'") && value.at(-1) === value[0]) {
			value = value.slice(1, -1);
		}
		values[match[1]] = value;
	}
	return values;
}

/** Sets `updates` in an env file's text, replacing those keys in place and keeping every other line. */
export function updateEnvFile(text: string, updates: Record<string, string>): string {
	const written = new Set<string>();
	const lines = text === '' ? [] : text.replace(/\r?\n$/, '').split(/\r?\n/);
	const updated: string[] = [];
	for (const line of lines) {
		const key = /^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=/.exec(line)?.[1];
		if (key === undefined || !(key in updates)) {
			updated.push(line);
		} else if (!written.has(key)) {
			// A later duplicate would win on the next read, so only the first occurrence survives.
			updated.push(`${key}=${updates[key]}`);
			written.add(key);
		}
	}
	for (const [key, value] of Object.entries(updates)) {
		if (!written.has(key)) {
			updated.push(`${key}=${value}`);
		}
	}
	return `${updated.join('\n')}\n`;
}

function readConfigFile(paths: Paths): Record<string, string> {
	try {
		return parseEnvFile(readFileSync(paths.configFile, 'utf8'));
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
			return {};
		}
		throw error;
	}
}

export function saveCredentials(paths: Paths, token: string, serverUrl: string): void {
	mkdirSync(paths.configDir, { recursive: true, mode: 0o700 });
	let existing = '';
	try {
		existing = readFileSync(paths.configFile, 'utf8');
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
			throw error;
		}
	}
	writeFileAtomic(
		paths.configFile,
		updateEnvFile(existing, { [TOKEN_KEY]: token, [URL_KEY]: serverUrl }),
		0o600
	);
}

/** Rejects anything but HTTPS, except plain HTTP to a loopback host for local development. */
export function validateServerUrl(value: string): URL {
	let url: URL;
	try {
		url = new URL(value);
	} catch {
		throw new Error(`Invalid server URL: ${value}`);
	}
	const loopback = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname);
	if (url.protocol !== 'https:' && !(url.protocol === 'http:' && loopback)) {
		throw new Error(`Server URL must use https (http is allowed only for localhost): ${value}`);
	}
	return url;
}

export interface Credentials {
	serverUrl: URL;
	token: string | undefined;
	/** A token was saved for a different server than the one in use, so it is not sent. */
	tokenWithheld: boolean;
	/** The saved token is overridden by the environment. */
	tokenFromEnv: boolean;
}

/**
 * The server and token for this invocation. A saved token is used only with the server it was
 * saved for; nothing is read from a `.env` in the current directory, so a checkout cannot point a
 * saved token at another origin.
 */
export function resolveCredentials(
	paths: Paths,
	env: NodeJS.ProcessEnv = process.env
): Credentials {
	const saved = readConfigFile(paths);
	const rawUrl = env[URL_KEY] || saved[URL_KEY] || DEFAULT_SERVER_URL;
	if (!rawUrl) {
		throw new Error(`No results server configured; set ${URL_KEY}`);
	}
	const serverUrl = validateServerUrl(rawUrl);
	if (env[TOKEN_KEY]) {
		return { serverUrl, token: env[TOKEN_KEY], tokenWithheld: false, tokenFromEnv: true };
	}
	const token = tokenForOrigin(saved, serverUrl);
	if (token) {
		return { serverUrl, token, tokenWithheld: false, tokenFromEnv: false };
	}
	return {
		serverUrl,
		token: undefined,
		tokenWithheld: Boolean(saved[TOKEN_KEY]),
		tokenFromEnv: false,
	};
}

/** The token saved for `serverUrl`'s origin, whatever the environment holds. */
export function savedToken(paths: Paths, serverUrl: URL): string | undefined {
	return tokenForOrigin(readConfigFile(paths), serverUrl);
}

function tokenForOrigin(saved: Record<string, string>, serverUrl: URL): string | undefined {
	return saved[TOKEN_KEY] && savedServerOrigin(saved[URL_KEY]) === serverUrl.origin
		? saved[TOKEN_KEY]
		: undefined;
}

/** A saved URL that no longer validates binds the saved token to nothing, so `setup` can replace it. */
function savedServerOrigin(url: string | undefined): string | undefined {
	if (!url) {
		return undefined;
	}
	try {
		return validateServerUrl(url).origin;
	} catch {
		return undefined;
	}
}

/** The environment for the npm install: the user's, minus the token (any case on Windows). */
export function childEnv(
	env: NodeJS.ProcessEnv = process.env,
	platform: NodeJS.Platform = process.platform
): NodeJS.ProcessEnv {
	return Object.fromEntries(
		Object.entries(env).filter(
			([key]) => (platform === 'win32' ? key.toUpperCase() : key) !== TOKEN_KEY
		)
	);
}

const RUNNER_ENV_KEYS = new Set([
	'CI',
	'COMSPEC',
	'FORCE_COLOR',
	'HOME',
	'LANG',
	'NO_COLOR',
	'PATH',
	'PATHEXT',
	'SYSTEMROOT',
	'TEMP',
	'TERM',
	'TMP',
	'TMPDIR',
	'USERPROFILE',
	'WINDIR',
]);

/**
 * The environment for the benchmark process, built from an allowlist. rocksdb-js reads tuning and
 * test switches from `ROCKSDB_JS_*` variables and Node.js reads `NODE_OPTIONS`; inherited, they would
 * change what is measured without changing the result's identity. Returns the dropped names too.
 * Windows variable names are case-insensitive (`Path`), so they are matched that way there.
 */
export function runnerEnv(
	env: NodeJS.ProcessEnv = process.env,
	platform: NodeJS.Platform = process.platform
): {
	env: NodeJS.ProcessEnv;
	dropped: string[];
} {
	const kept: NodeJS.ProcessEnv = {};
	const dropped: string[] = [];
	for (const [key, value] of Object.entries(env)) {
		const name = platform === 'win32' ? key.toUpperCase() : key;
		if (RUNNER_ENV_KEYS.has(name) || name.startsWith('LC_')) {
			kept[key] = value;
		} else if (
			name === 'NODE_OPTIONS' ||
			(name.startsWith('ROCKSDB_JS_') && !name.startsWith('ROCKSDB_JS_BENCH_'))
		) {
			dropped.push(key);
		}
	}
	return { env: kept, dropped: dropped.sort() };
}
