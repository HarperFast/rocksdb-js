import {
	childEnv,
	parseEnvFile,
	type Paths,
	resolveCredentials,
	resolvePaths,
	runnerEnv,
	saveCredentials,
	savedToken,
	TOKEN_KEY,
	updateEnvFile,
	URL_KEY,
	validateServerUrl,
} from '../src/config.ts';
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

describe('env file', () => {
	it('parses keys, quotes, comments and export prefixes', () => {
		expect(
			parseEnvFile(`# comment\nA=1\nexport B="two words"\nC='3'\n\nbad line\nD= spaced \n`)
		).toEqual({ A: '1', B: 'two words', C: '3', D: 'spaced' });
	});

	it('replaces keys in place and keeps every other line', () => {
		const text = '# keep me\nOTHER=x\nROCKSDB_JS_BENCH_TOKEN=old\n';
		expect(updateEnvFile(text, { [TOKEN_KEY]: 'new', [URL_KEY]: 'https://a.example' })).toBe(
			'# keep me\nOTHER=x\nROCKSDB_JS_BENCH_TOKEN=new\nROCKSDB_JS_BENCH_URL=https://a.example\n'
		);
	});
});

describe('updateEnvFile duplicates', () => {
	it('keeps only the first occurrence of an updated key', () => {
		expect(updateEnvFile(`${TOKEN_KEY}=a\nOTHER=1\n${TOKEN_KEY}=b\n`, { [TOKEN_KEY]: 'new' })).toBe(
			`${TOKEN_KEY}=new\nOTHER=1\n`
		);
	});
});

describe('validateServerUrl', () => {
	it('accepts https and loopback http', () => {
		expect(validateServerUrl('https://bench.example/').origin).toBe('https://bench.example');
		expect(validateServerUrl('http://localhost:9926').port).toBe('9926');
		expect(validateServerUrl('http://127.0.0.1:9926').hostname).toBe('127.0.0.1');
	});

	it('rejects plain http to another host and garbage', () => {
		expect(() => validateServerUrl('http://bench.example')).toThrow(/https/);
		expect(() => validateServerUrl('not a url')).toThrow(/Invalid/);
	});
});

describe('resolvePaths', () => {
	it('treats an empty variable as unset rather than the current directory', () => {
		const paths = resolvePaths(
			{ XDG_CONFIG_HOME: '', XDG_CACHE_HOME: '', ROCKSDB_JS_BENCH_DATA_DIR: '' },
			'linux',
			'/home/u'
		);
		expect(paths.configFile).toBe('/home/u/.config/rocksdb-js-bench/.env');
		expect(paths.dataDir).toBe('/home/u/.cache/rocksdb-js-bench/data');
	});

	it('follows XDG on POSIX and APPDATA on Windows', () => {
		const posix = resolvePaths(
			{ XDG_CONFIG_HOME: '/cfg', XDG_CACHE_HOME: '/cache' },
			'linux',
			'/home/u'
		);
		expect(posix.configFile).toBe('/cfg/rocksdb-js-bench/.env');
		expect(posix.dataDir).toBe('/cache/rocksdb-js-bench/data');
		expect(resolvePaths({}, 'darwin', '/Users/u').configDir).toBe(
			'/Users/u/.config/rocksdb-js-bench'
		);
		expect(resolvePaths({ APPDATA: 'C:\\Roaming' }, 'win32', 'C:\\Users\\u').configDir).toBe(
			'C:\\Roaming\\rocksdb-js-bench'
		);
		expect(resolvePaths({}, 'win32', 'C:\\Users\\u').dataDir).toBe(
			'C:\\Users\\u\\AppData\\Local\\rocksdb-js-bench\\data'
		);
	});
});

describe('credentials', () => {
	let dir: string;
	let paths: Paths;

	beforeEach(() => {
		dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-config-'));
		paths = resolvePaths({ XDG_CONFIG_HOME: dir, XDG_CACHE_HOME: dir }, 'linux', dir);
	});

	afterEach(() => {
		if (dir) {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('saves the token with mode 0600 and keeps other keys', () => {
		saveCredentials(paths, 'first', 'https://bench.example/');
		writeFileSync(paths.configFile, `${readFileSync(paths.configFile, 'utf8')}MINE=keep\n`);
		saveCredentials(paths, 'second', 'https://bench.example/');
		const values = parseEnvFile(readFileSync(paths.configFile, 'utf8'));
		expect(values).toEqual({
			[TOKEN_KEY]: 'second',
			[URL_KEY]: 'https://bench.example/',
			MINE: 'keep',
		});
		if (process.platform !== 'win32') {
			expect(statSync(paths.configFile).mode & 0o777).toBe(0o600);
		}
	});

	it('uses a saved token only with the server it was saved for', () => {
		saveCredentials(paths, 'secret', 'https://bench.example/');
		const same = resolveCredentials(paths, {});
		expect(same.token).toBe('secret');

		const other = resolveCredentials(paths, { [URL_KEY]: 'https://attacker.example' });
		expect(other.token).toBeUndefined();
		expect(other.tokenWithheld).toBe(true);
		expect(other.serverUrl.origin).toBe('https://attacker.example');
	});

	it('withholds a token saved for a URL that no longer validates', () => {
		saveCredentials(paths, 'secret', 'http://bench.example/');
		const credentials = resolveCredentials(paths, { [URL_KEY]: 'https://bench.example' });
		expect(credentials).toMatchObject({ token: undefined, tokenWithheld: true });
	});

	it('prefers an environment token and reports it', () => {
		saveCredentials(paths, 'saved', 'https://bench.example/');
		const credentials = resolveCredentials(paths, { [TOKEN_KEY]: 'from-env' });
		expect(credentials).toMatchObject({ token: 'from-env', tokenFromEnv: true });
	});

	it('reads the token saved for a server, ignoring the environment', () => {
		expect(savedToken(paths, new URL('https://bench.example'))).toBeUndefined();
		saveCredentials(paths, 'saved', 'https://bench.example/');
		expect(savedToken(paths, new URL('https://bench.example/api'))).toBe('saved');
		expect(savedToken(paths, new URL('https://other.example'))).toBeUndefined();
	});

	it('requires a server URL', () => {
		expect(() => resolveCredentials(paths, {})).toThrow(new RegExp(URL_KEY));
	});
});

describe('childEnv', () => {
	it('never passes the token to child processes', () => {
		expect(childEnv({ [TOKEN_KEY]: 'secret', PATH: '/bin' })).toEqual({ PATH: '/bin' });
	});

	it('strips the token in any case on Windows', () => {
		expect(childEnv({ rocksdb_js_bench_token: 'secret', Path: 'C:\\bin' }, 'win32')).toEqual({
			Path: 'C:\\bin',
		});
	});
});

describe('runnerEnv', () => {
	it('passes an allowlist and reports the tuning switches it drops', () => {
		const { env, dropped } = runnerEnv({
			PATH: '/bin',
			HOME: '/home/u',
			LC_ALL: 'C',
			[TOKEN_KEY]: 'secret',
			[URL_KEY]: 'https://bench.example',
			ROCKSDB_JS_COMMIT_THREAD: '0',
			NODE_OPTIONS: '--max-old-space-size=64',
			AWS_SECRET_ACCESS_KEY: 'x',
		});
		expect(env).toEqual({ PATH: '/bin', HOME: '/home/u', LC_ALL: 'C' });
		expect(dropped).toEqual(['NODE_OPTIONS', 'ROCKSDB_JS_COMMIT_THREAD']);
	});

	it('matches Windows variable names case-insensitively', () => {
		const { env, dropped } = runnerEnv(
			{ Path: 'C:\\bin', SystemRoot: 'C:\\Windows', rocksdb_js_commit_thread: '0' },
			'win32'
		);
		expect(env).toEqual({ Path: 'C:\\bin', SystemRoot: 'C:\\Windows' });
		expect(dropped).toEqual(['rocksdb_js_commit_thread']);
	});
});
