import { writeFileAtomic } from './fs.ts';
import { mkdirSync, readFileSync } from 'node:fs';
import os from 'node:os';
import { join } from 'node:path';

export const TOKEN_KEY = 'ROCKSDB_JS_BENCH_TOKEN';
export const URL_KEY = 'ROCKSDB_JS_BENCH_URL';

/** The results site. Unset until it is deployed; `ROCKSDB_JS_BENCH_URL` supplies it meanwhile. */
export const DEFAULT_SERVER_URL: string | undefined = undefined;

export interface Paths {
	configDir: string;
	configFile: string;
	cacheDir: string;
	versionsDir: string;
	dataDir: string;
}

export function resolvePaths(
	env: NodeJS.ProcessEnv = process.env,
	platform: NodeJS.Platform = process.platform,
	home: string = os.homedir()
): Paths {
	const configBase =
		platform === 'win32'
			? (env.APPDATA ?? join(home, 'AppData', 'Roaming'))
			: (env.XDG_CONFIG_HOME ?? join(home, '.config'));
	const cacheBase =
		platform === 'win32'
			? (env.LOCALAPPDATA ?? join(home, 'AppData', 'Local'))
			: (env.XDG_CACHE_HOME ?? join(home, '.cache'));
	const configDir = join(configBase, 'rocksdb-js-bench');
	const cacheDir = join(cacheBase, 'rocksdb-js-bench');
	return {
		configDir,
		configFile: join(configDir, '.env'),
		cacheDir,
		versionsDir: join(cacheDir, 'versions'),
		dataDir: env.ROCKSDB_JS_BENCH_DATA_DIR ?? join(cacheDir, 'data'),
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
	const pending = new Map(Object.entries(updates));
	const lines = text === '' ? [] : text.replace(/\r?\n$/, '').split(/\r?\n/);
	const updated = lines.map((line) => {
		const key = /^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=/.exec(line)?.[1];
		if (key && pending.has(key)) {
			const value = pending.get(key)!;
			pending.delete(key);
			return `${key}=${value}`;
		}
		return line;
	});
	for (const [key, value] of pending) {
		updated.push(`${key}=${value}`);
	}
	return `${updated.join('\n')}\n`;
}

export function readConfigFile(paths: Paths): Record<string, string> {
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
	const savedToken = saved[TOKEN_KEY];
	const savedOrigin = saved[URL_KEY] ? validateServerUrl(saved[URL_KEY]).origin : undefined;
	if (savedToken && savedOrigin === serverUrl.origin) {
		return { serverUrl, token: savedToken, tokenWithheld: false, tokenFromEnv: false };
	}
	return { serverUrl, token: undefined, tokenWithheld: Boolean(savedToken), tokenFromEnv: false };
}

/** The environment for child processes: never the token. */
export function childEnv(env: NodeJS.ProcessEnv = process.env): NodeJS.ProcessEnv {
	const { [TOKEN_KEY]: _token, ...rest } = env;
	return rest;
}
