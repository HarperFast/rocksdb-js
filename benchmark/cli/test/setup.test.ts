import {
	AuthorizationDeclined,
	confirm,
	installIssuedToken,
	installToken,
	obtainToken,
	resolveClientId,
	setupCommand,
	tokenName,
} from '../src/commands/setup.ts';
import {
	type Paths,
	resolvePaths,
	saveCredentials,
	savedToken,
	TOKEN_KEY,
	URL_KEY,
} from '../src/config.ts';
import { MAX_TOKEN_NAME_LENGTH, TOKEN_LIMIT_CODE } from '../src/contract.ts';
import { mkdtempSync, rmSync } from 'node:fs';
import { hostname, tmpdir } from 'node:os';
import { join } from 'node:path';
import { PassThrough } from 'node:stream';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const serverUrl = new URL('https://bench.example');
const EXCHANGED = `rjsb_${'N'.repeat(43)}`;

interface Call {
	method: string;
	url: string;
	authorization: string | undefined;
	body: string | undefined;
}

/** Answers each request from `routes`, keyed by method and URL without the query. */
function routedFetch(routes: Record<string, () => Response>): {
	fetch: typeof fetch;
	calls: Call[];
} {
	const calls: Call[] = [];
	const fetch = (async (url: string | URL, init: RequestInit) => {
		const method = init.method ?? 'GET';
		const headers = (init.headers ?? {}) as Record<string, string>;
		calls.push({
			method,
			url: String(url),
			authorization: headers.authorization,
			body: init.body === undefined ? undefined : String(init.body),
		});
		const route = routes[`${method} ${String(url).split('?')[0]}`];
		if (!route) {
			throw new Error(`unexpected request ${method} ${url}`);
		}
		return route();
	}) as unknown as typeof fetch;
	return { fetch, calls };
}

const json = (body: unknown, status: number = 200) =>
	new Response(JSON.stringify(body), { status });

const OTHER_APP_URL = 'GET https://api.github.com/apps/other-app';
const otherApp =
	(clientId = 'Iv1.other') =>
	() =>
		json({
			slug: 'other-app',
			name: 'Other App',
			client_id: clientId,
			owner: { login: 'SomeOrg' },
			permissions: { members: 'read' },
		});

const member = (login: string) => () =>
	json({ login, githubId: 7, member: true, tokenExpiresAt: '2027-03-01T00:00:00Z' });

describe('resolveClientId', () => {
	it('uses the pinned id for the default server without asking it', async () => {
		const { fetch, calls } = routedFetch({});
		await expect(
			resolveClientId(new URL('https://bench.example/x'), fetch, {
				serverUrl: 'https://bench.example',
				clientId: 'Iv1.pinned',
			})
		).resolves.toEqual({ clientId: 'Iv1.pinned', pinned: true });
		expect(calls).toHaveLength(0);
	});

	it('asks any other server, and reports that it was not pinned', async () => {
		const { fetch } = routedFetch({
			'GET https://other.example/api/v1/auth/github': () =>
				json({ clientId: 'Iv1.other', appSlug: 'other-app' }),
		});
		await expect(
			resolveClientId(new URL('https://other.example'), fetch, {
				serverUrl: 'https://bench.example',
				clientId: 'Iv1.pinned',
			})
		).resolves.toEqual({ clientId: 'Iv1.other', pinned: false, appSlug: 'other-app' });
	});
});

describe('tokenName', () => {
	it('keeps an ordinary host name', () => {
		expect(tokenName('build-box.local')).toBe('build-box.local');
	});

	it('fits a long name to the limit the server accepts', () => {
		expect(tokenName(` ${'a'.repeat(300)} `)).toBe('a'.repeat(MAX_TOKEN_NAME_LENGTH));
	});

	it('drops control characters and the spaces a cut leaves at the end', () => {
		expect(tokenName(`host\u0007name${' '.repeat(MAX_TOKEN_NAME_LENGTH)}x`)).toBe('hostname');
	});

	it('names an empty or blank host "unknown"', () => {
		expect(tokenName('')).toBe('unknown');
		expect(tokenName(' \t\n')).toBe('unknown');
	});
});

describe('obtainToken', () => {
	afterEach(() => {
		vi.restoreAllMocks();
	});

	function deviceFlowRoutes(clientId: string) {
		return {
			'POST https://github.com/login/device/code': () =>
				json({
					device_code: 'dc',
					user_code: 'ABCD-1234',
					verification_uri: 'https://github.com/login/device',
					expires_in: 900,
					interval: 5,
				}),
			'POST https://github.com/login/oauth/access_token': () =>
				json({ access_token: `ghu_for_${clientId}` }),
			'POST https://bench.example/api/v1/tokens': () =>
				json({
					token: EXCHANGED,
					expiresAt: '2027-03-01T00:00:00Z',
					login: 'octo',
					githubId: 7,
				}),
		};
	}

	it('exchanges the GitHub token for a submit token without printing it', async () => {
		const output: string[] = [];
		vi.spyOn(console, 'log').mockImplementation((line) => output.push(String(line)));
		vi.spyOn(console, 'warn').mockImplementation((line) => output.push(String(line)));
		const { fetch, calls } = routedFetch(deviceFlowRoutes('Iv1.pinned'));
		await expect(
			obtainToken(serverUrl, {
				fetch,
				delay: async () => {},
				defaults: { serverUrl: serverUrl.href, clientId: 'Iv1.pinned' },
			})
		).resolves.toMatchObject({ token: EXCHANGED, login: 'octo' });
		const exchange = calls.find((call) => call.url.endsWith('/api/v1/tokens'))!;
		expect(JSON.parse(exchange.body!)).toEqual({
			githubToken: 'ghu_for_Iv1.pinned',
			name: tokenName(hostname()),
			revokeExisting: false,
		});
		expect(exchange.authorization).toBeUndefined();
		const printed = output.join('\n');
		expect(printed).toContain('ABCD-1234');
		expect(printed).toContain('https://github.com/login/device');
		expect(printed).not.toContain('ghu_');
		expect(printed).not.toMatch(/Warning/);
	});

	it('warns, naming the server, before authorizing an App another server chose', async () => {
		const events: string[] = [];
		vi.spyOn(console, 'log').mockImplementation((line) => events.push(`log ${line}`));
		vi.spyOn(console, 'warn').mockImplementation((line) => events.push(`warn ${line}`));
		const { fetch } = routedFetch({
			...deviceFlowRoutes('Iv1.other'),
			'GET https://bench.example/api/v1/auth/github': () =>
				json({ clientId: 'Iv1.other', appSlug: 'other-app' }),
			[OTHER_APP_URL]: otherApp(),
		});
		await obtainToken(serverUrl, {
			fetch,
			delay: async () => {},
			defaults: { serverUrl: undefined, clientId: undefined },
			interactive: true,
			confirm: async (question) => {
				events.push(`confirm ${question}`);
				return true;
			},
		});
		const warning = events.findIndex((event) => event.startsWith('warn'));
		const confirmed = events.findIndex((event) => event.startsWith('confirm'));
		const code = events.findIndex((event) => event.includes('ABCD-1234'));
		expect(warning).toBeGreaterThanOrEqual(0);
		expect(warning).toBeLessThan(confirmed);
		expect(confirmed).toBeLessThan(code);
		expect(events[warning]).toContain('https://bench.example');
		expect(events[warning]).toContain(
			'Other App, owned by SomeOrg (https://github.com/apps/other-app)'
		);
		expect(events[warning]).toContain('It can read members.');
		expect(events[warning]).not.toContain('Iv1.other');
		expect(events[confirmed]).toBe('confirm Authorize "Other App"? [y/N] ');
	});

	it.each([
		['declined', { interactive: true, confirm: async () => false }],
		['without a terminal', { interactive: false, confirm: async () => true }],
	])('authorizes nothing for an App another server chose when %s', async (_, prompt) => {
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		const { fetch, calls } = routedFetch({
			...deviceFlowRoutes('Iv1.other'),
			'GET https://bench.example/api/v1/auth/github': () =>
				json({ clientId: 'Iv1.other', appSlug: 'other-app' }),
			[OTHER_APP_URL]: otherApp(),
		});
		await expect(
			obtainToken(serverUrl, {
				fetch,
				delay: async () => {},
				defaults: { serverUrl: undefined, clientId: undefined },
				...prompt,
			})
		).rejects.toBeInstanceOf(AuthorizationDeclined);
		expect(calls.map((call) => call.url)).toEqual([
			'https://bench.example/api/v1/auth/github',
			'https://api.github.com/apps/other-app',
		]);
	});

	it('refuses an App whose client id is not the one the server gave', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const confirm = vi.fn(async () => true);
		const { fetch, calls } = routedFetch({
			...deviceFlowRoutes('Iv1.other'),
			'GET https://bench.example/api/v1/auth/github': () =>
				json({ clientId: 'Iv1.other', appSlug: 'other-app' }),
			[OTHER_APP_URL]: otherApp('Iv1.trusted'),
		});
		await expect(
			obtainToken(serverUrl, {
				fetch,
				delay: async () => {},
				defaults: { serverUrl: undefined, clientId: undefined },
				interactive: true,
				confirm,
			})
		).rejects.toThrow(/not that App's/);
		expect(confirm).not.toHaveBeenCalled();
		expect(warn).not.toHaveBeenCalled();
		expect(calls.map((call) => call.url)).not.toContain('https://github.com/login/device/code');
	});

	it('asks for no confirmation for the default server', async () => {
		vi.spyOn(console, 'log').mockImplementation(() => {});
		const { fetch } = routedFetch(deviceFlowRoutes('Iv1.pinned'));
		const confirm = vi.fn(async () => false);
		await obtainToken(serverUrl, {
			fetch,
			delay: async () => {},
			defaults: { serverUrl: serverUrl.href, clientId: 'Iv1.pinned' },
			interactive: false,
			confirm,
		});
		expect(confirm).not.toHaveBeenCalled();
	});
});

describe('installIssuedToken', () => {
	let dir: string;
	let paths: Paths;
	const issued = {
		token: 'rjsb_new',
		expiresAt: '2027-03-01T00:00:00Z',
		login: 'octo',
		githubId: 7,
	};

	beforeEach(() => {
		dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-setup-'));
		paths = resolvePaths({ XDG_CONFIG_HOME: dir, XDG_CACHE_HOME: dir }, 'linux', dir);
		vi.spyOn(console, 'log').mockImplementation(() => {});
	});

	afterEach(() => {
		vi.restoreAllMocks();
		rmSync(dir, { recursive: true, force: true });
	});

	function install(whoamiResponse: () => Response) {
		saveCredentials(paths, 'rjsb_old', serverUrl.href);
		const warnings: string[] = [];
		vi.spyOn(console, 'warn').mockImplementation((line) => warnings.push(String(line)));
		const { fetch, calls } = routedFetch({
			'GET https://bench.example/api/v1/whoami': whoamiResponse,
			'DELETE https://bench.example/api/v1/tokens/current': () =>
				new Response(null, { status: 204 }),
		});
		const requests = () => calls.map((call) => `${call.method} ${call.authorization}`);
		return {
			result: installIssuedToken(paths, serverUrl, issued, 'rjsb_old', fetch),
			warnings,
			requests,
		};
	}

	it('saves the token, then revokes the one it replaced once the server accepts it', async () => {
		const { result, warnings, requests } = install(() =>
			json({ login: 'octo', githubId: 7, member: false, tokenExpiresAt: null })
		);
		await expect(result).resolves.toBe(0);
		expect(savedToken(paths, serverUrl)).toBe('rjsb_new');
		expect(warnings.join('\n')).toMatch(/no longer reports octo as a HarperFast member/);
		expect(requests()).toEqual(['GET Bearer rjsb_new', 'DELETE Bearer rjsb_old']);
	});

	it('keeps the previous token when the server refuses the new one', async () => {
		const { result, warnings, requests } = install(() =>
			json({ error: 'Invalid token', code: 'unauthorized' }, 401)
		);
		await expect(result).resolves.toBe(1);
		expect(savedToken(paths, serverUrl)).toBe('rjsb_old');
		expect(warnings.join('\n')).toMatch(/refused the new token .*previous token stays saved/);
		expect(requests()).toEqual(['GET Bearer rjsb_new']);
	});

	it('keeps the previous token and discards the new one when the server cannot confirm it', async () => {
		const { result, warnings, requests } = install(() =>
			json({ error: 'GitHub is down', code: 'upstream-unavailable' }, 502)
		);
		await expect(result).resolves.toBe(1);
		expect(savedToken(paths, serverUrl)).toBe('rjsb_old');
		expect(warnings.join('\n')).toMatch(/previous token stays saved/);
		expect(requests()).toEqual([
			'GET Bearer rjsb_new',
			'GET Bearer rjsb_old',
			'DELETE Bearer rjsb_new',
		]);
	});

	it('saves an unconfirmed token when there is no previous one', async () => {
		const warnings: string[] = [];
		vi.spyOn(console, 'warn').mockImplementation((line) => warnings.push(String(line)));
		const { fetch, calls } = routedFetch({
			'GET https://bench.example/api/v1/whoami': () =>
				json({ error: 'GitHub is down', code: 'upstream-unavailable' }, 502),
		});
		await expect(installIssuedToken(paths, serverUrl, issued, undefined, fetch)).resolves.toBe(0);
		expect(savedToken(paths, serverUrl)).toBe('rjsb_new');
		expect(warnings.join('\n')).toMatch(/could not confirm the new token/);
		expect(calls).toHaveLength(1);
	});

	it('after --revoke-all, saves the previous token again and leaves it unrevoked when the new one is refused', async () => {
		saveCredentials(paths, 'rjsb_old', serverUrl.href);
		const warnings: string[] = [];
		vi.spyOn(console, 'warn').mockImplementation((line) => warnings.push(String(line)));
		const { fetch, calls } = routedFetch({
			'GET https://bench.example/api/v1/whoami': () =>
				json({ error: 'Invalid token', code: 'unauthorized' }, 401),
			'DELETE https://bench.example/api/v1/tokens/current': () =>
				new Response(null, { status: 204 }),
		});
		await expect(
			installIssuedToken(paths, serverUrl, issued, 'rjsb_old', fetch, true)
		).resolves.toBe(1);
		expect(savedToken(paths, serverUrl)).toBe('rjsb_old');
		expect(warnings.join('\n')).toMatch(/previous token is saved again/);
		expect(calls.map((call) => `${call.method} ${call.authorization}`)).toEqual([
			'GET Bearer rjsb_new',
		]);
	});
});

describe('installToken', () => {
	let dir: string;
	let paths: Paths;
	const savedTokenKey = process.env[TOKEN_KEY];

	beforeEach(() => {
		dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-setup-'));
		paths = resolvePaths({ XDG_CONFIG_HOME: dir, XDG_CACHE_HOME: dir }, 'linux', dir);
		delete process.env[TOKEN_KEY];
		vi.spyOn(console, 'log').mockImplementation(() => {});
	});

	afterEach(() => {
		vi.restoreAllMocks();
		if (savedTokenKey !== undefined) {
			process.env[TOKEN_KEY] = savedTokenKey;
		}
		rmSync(dir, { recursive: true, force: true });
	});

	const revocations = (calls: Call[]) =>
		calls.filter((call) => call.method === 'DELETE').map((call) => call.authorization);

	it('saves the new token, then revokes only the one it replaced', async () => {
		saveCredentials(paths, 'rjsb_old', serverUrl.href);
		const { fetch, calls } = routedFetch({
			'GET https://bench.example/api/v1/whoami': member('octo'),
			'DELETE https://bench.example/api/v1/tokens/current': () =>
				new Response(null, { status: 204 }),
		});
		const replaced = savedToken(paths, serverUrl);
		await expect(installToken(paths, serverUrl, 'rjsb_new', replaced, fetch)).resolves.toBe(0);
		expect(savedToken(paths, serverUrl)).toBe('rjsb_new');
		expect(calls.map((call) => `${call.method} ${call.authorization}`)).toEqual([
			'GET Bearer rjsb_new',
			'DELETE Bearer rjsb_old',
		]);
	});

	it('revokes nothing when no token was saved for this server', async () => {
		saveCredentials(paths, 'rjsb_elsewhere', 'https://other.example');
		const { fetch, calls } = routedFetch({
			'GET https://bench.example/api/v1/whoami': member('octo'),
		});
		const replaced = savedToken(paths, serverUrl);
		expect(replaced).toBeUndefined();
		await expect(installToken(paths, serverUrl, 'rjsb_new', replaced, fetch)).resolves.toBe(0);
		expect(revocations(calls)).toEqual([]);
	});

	it('does not revoke a token that was saved again unchanged', async () => {
		const { fetch, calls } = routedFetch({
			'GET https://bench.example/api/v1/whoami': member('octo'),
		});
		await installToken(paths, serverUrl, 'rjsb_same', 'rjsb_same', fetch);
		expect(revocations(calls)).toEqual([]);
	});

	it('keeps the old token, revoking nothing, when the new one is refused', async () => {
		saveCredentials(paths, 'rjsb_old', serverUrl.href);
		vi.spyOn(console, 'error').mockImplementation(() => {});
		const { fetch, calls } = routedFetch({
			'GET https://bench.example/api/v1/whoami': () =>
				json({ login: 'octo', githubId: 7, member: false, tokenExpiresAt: null }),
		});
		await expect(installToken(paths, serverUrl, 'rjsb_new', 'rjsb_old', fetch)).resolves.toBe(1);
		expect(savedToken(paths, serverUrl)).toBe('rjsb_old');
		expect(revocations(calls)).toEqual([]);
	});

	it('warns, but succeeds, when the old token cannot be revoked', async () => {
		const warnings: string[] = [];
		vi.spyOn(console, 'warn').mockImplementation((line) => warnings.push(String(line)));
		const { fetch } = routedFetch({
			'GET https://bench.example/api/v1/whoami': member('octo'),
			'DELETE https://bench.example/api/v1/tokens/current': () =>
				json({ error: 'unavailable', code: 'ERR_UNAVAILABLE' }, 503),
		});
		await expect(installToken(paths, serverUrl, 'rjsb_new', 'rjsb_old', fetch)).resolves.toBe(0);
		expect(savedToken(paths, serverUrl)).toBe('rjsb_new');
		expect(warnings.join('\n')).toMatch(/could not confirm the replaced token was revoked/);
	});

	it('stays quiet when the old token was already invalid', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const { fetch } = routedFetch({
			'GET https://bench.example/api/v1/whoami': member('octo'),
			'DELETE https://bench.example/api/v1/tokens/current': () =>
				json({ error: 'invalid token', code: 'ERR_UNAUTHORIZED' }, 401),
		});
		await expect(installToken(paths, serverUrl, 'rjsb_new', 'rjsb_old', fetch)).resolves.toBe(0);
		expect(warn).not.toHaveBeenCalled();
	});
});

describe('setupCommand', () => {
	let dir: string;
	let paths: Paths;
	const savedEnv = { [TOKEN_KEY]: process.env[TOKEN_KEY], [URL_KEY]: process.env[URL_KEY] };

	beforeEach(() => {
		dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-setup-'));
		paths = resolvePaths({ XDG_CONFIG_HOME: dir, XDG_CACHE_HOME: dir }, 'linux', dir);
		delete process.env[TOKEN_KEY];
		process.env[URL_KEY] = serverUrl.href;
	});

	afterEach(() => {
		vi.restoreAllMocks();
		for (const [key, value] of Object.entries(savedEnv)) {
			if (value === undefined) {
				delete process.env[key];
			} else {
				process.env[key] = value;
			}
		}
		rmSync(dir, { recursive: true, force: true });
	});

	function setupRoutes(exchange: () => Response) {
		return {
			'POST https://github.com/login/device/code': () =>
				json({
					device_code: 'dc',
					user_code: 'ABCD-1234',
					verification_uri: 'https://github.com/login/device',
					expires_in: 900,
					interval: 5,
				}),
			'POST https://github.com/login/oauth/access_token': () => json({ access_token: 'ghu_x' }),
			'POST https://bench.example/api/v1/tokens': exchange,
			'GET https://bench.example/api/v1/whoami': member('octo'),
		};
	}

	const dependencies = (fetch: typeof globalThis.fetch) => ({
		fetch,
		delay: async () => {},
		defaults: { serverUrl: serverUrl.href, clientId: 'Iv1.pinned' },
		interactive: true,
		confirm: async () => true,
	});

	it('--revoke-all asks the server to revoke every token, then retires the replaced one in case it was another account', async () => {
		saveCredentials(paths, 'rjsb_old', serverUrl.href);
		const output: string[] = [];
		const warnings: string[] = [];
		vi.spyOn(console, 'log').mockImplementation((line) => output.push(String(line)));
		vi.spyOn(console, 'warn').mockImplementation((line) => warnings.push(String(line)));
		const { fetch, calls } = routedFetch({
			...setupRoutes(() =>
				json(
					{
						token: EXCHANGED,
						expiresAt: '2027-03-01T00:00:00Z',
						login: 'octo',
						githubId: 7,
					},
					201
				)
			),
			// Same account: the exchange already revoked it.
			'DELETE https://bench.example/api/v1/tokens/current': () =>
				json({ error: 'Invalid token', code: 'unauthorized' }, 401),
		});
		await expect(setupCommand(paths, { revokeAll: true }, dependencies(fetch))).resolves.toBe(0);
		const exchange = calls.find((call) => call.url.endsWith('/api/v1/tokens'))!;
		expect(JSON.parse(exchange.body!).revokeExisting).toBe(true);
		expect(
			calls.filter((call) => call.method === 'DELETE').map((call) => call.authorization)
		).toEqual(['Bearer rjsb_old']);
		expect(savedToken(paths, serverUrl)).toBe(EXCHANGED);
		expect(output.join('\n')).toMatch(/signing out every machine/);
		expect(warnings).toEqual([]);
	});

	it('--revoke-all keeps the issued token and retires the replaced one when the confirmation fails', async () => {
		saveCredentials(paths, 'rjsb_old', serverUrl.href);
		vi.spyOn(console, 'log').mockImplementation(() => {});
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		const { fetch, calls } = routedFetch({
			...setupRoutes(() =>
				json(
					{ token: EXCHANGED, expiresAt: '2027-03-01T00:00:00Z', login: 'octo', githubId: 7 },
					201
				)
			),
			'GET https://bench.example/api/v1/whoami': () =>
				json({ error: 'GitHub is down', code: 'upstream-unavailable' }, 502),
			'DELETE https://bench.example/api/v1/tokens/current': () =>
				new Response(null, { status: 204 }),
		});
		await expect(setupCommand(paths, { revokeAll: true }, dependencies(fetch))).resolves.toBe(0);
		expect(savedToken(paths, serverUrl)).toBe(EXCHANGED);
		// Another account's token: still revoked, as --revoke-all asked.
		expect(
			calls.filter((call) => call.method === 'DELETE').map((call) => call.authorization)
		).toEqual(['Bearer rjsb_old']);
	});

	it('keeps an unconfirmed new token when the saved one is refused by then', async () => {
		saveCredentials(paths, 'rjsb_expiring', serverUrl.href);
		vi.spyOn(console, 'log').mockImplementation(() => {});
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		const answers = [
			member('octo'),
			() => json({ error: 'GitHub is down', code: 'upstream-unavailable' }, 502),
			() => json({ error: 'Token expired', code: 'unauthorized' }, 401),
		];
		const { fetch, calls } = routedFetch({
			...setupRoutes(() =>
				json(
					{ token: EXCHANGED, expiresAt: '2027-06-01T00:00:00Z', login: 'octo', githubId: 7 },
					201
				)
			),
			'GET https://bench.example/api/v1/whoami': () => answers.shift()!(),
		});
		await expect(setupCommand(paths, { revokeAll: false }, dependencies(fetch))).resolves.toBe(0);
		expect(savedToken(paths, serverUrl)).toBe(EXCHANGED);
		expect(
			calls.filter((call) => call.url.endsWith('/whoami')).map((call) => call.authorization)
		).toEqual(['Bearer rjsb_expiring', `Bearer ${EXCHANGED}`, 'Bearer rjsb_expiring']);
		expect(calls.filter((call) => call.method === 'DELETE')).toEqual([]);
	});

	it('keeps an unconfirmed new token when the saved one was already refused', async () => {
		saveCredentials(paths, 'rjsb_expired', serverUrl.href);
		vi.spyOn(console, 'log').mockImplementation(() => {});
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		let whoamiCalls = 0;
		const { fetch, calls } = routedFetch({
			...setupRoutes(() =>
				json(
					{ token: EXCHANGED, expiresAt: '2027-03-01T00:00:00Z', login: 'octo', githubId: 7 },
					201
				)
			),
			'GET https://bench.example/api/v1/whoami': () =>
				++whoamiCalls === 1
					? json({ error: 'Invalid token', code: 'unauthorized' }, 401)
					: json({ error: 'GitHub is down', code: 'upstream-unavailable' }, 502),
		});
		await expect(setupCommand(paths, { revokeAll: false }, dependencies(fetch))).resolves.toBe(0);
		expect(savedToken(paths, serverUrl)).toBe(EXCHANGED);
		expect(calls.filter((call) => call.method === 'DELETE')).toEqual([]);
	});

	it('does not revoke a saved token the server already refused when stdin supplies the new one', async () => {
		saveCredentials(paths, 'rjsb_expired', serverUrl.href);
		vi.spyOn(console, 'log').mockImplementation(() => {});
		vi.spyOn(console, 'error').mockImplementation(() => {});
		let whoamiCalls = 0;
		const { fetch, calls } = routedFetch({
			'GET https://bench.example/api/v1/whoami': () =>
				++whoamiCalls === 1
					? json({ error: 'Invalid token', code: 'unauthorized' }, 401)
					: member('octo')(),
		});
		const stdin: AsyncIterable<string> = {
			[Symbol.asyncIterator]: () => {
				let done = false;
				return {
					next: async () =>
						done
							? { done: true, value: undefined }
							: ((done = true), { done: false, value: `${EXCHANGED}\n` }),
				};
			},
		};
		await expect(
			setupCommand(
				paths,
				{ revokeAll: false },
				{ ...dependencies(fetch), interactive: false, stdin }
			)
		).resolves.toBe(0);
		expect(savedToken(paths, serverUrl)).toBe(EXCHANGED);
		expect(calls.map((call) => call.authorization)).toEqual([
			'Bearer rjsb_expired',
			`Bearer ${EXCHANGED}`,
		]);
	});

	it('tells an account at the token limit to re-run with --revoke-all', async () => {
		vi.spyOn(console, 'log').mockImplementation(() => {});
		const errors: string[] = [];
		vi.spyOn(console, 'error').mockImplementation((line) => errors.push(String(line)));
		const { fetch, calls } = routedFetch(
			setupRoutes(() => json({ error: 'too many tokens', code: TOKEN_LIMIT_CODE }, 409))
		);
		await expect(setupCommand(paths, { revokeAll: false }, dependencies(fetch))).resolves.toBe(1);
		const exchange = calls.find((call) => call.url.endsWith('/api/v1/tokens'))!;
		expect(JSON.parse(exchange.body!).revokeExisting).toBe(false);
		const printed = errors.join('\n');
		expect(printed).toContain('rocksdb-js-bench setup --revoke-all');
		expect(printed).toContain('signs out every machine');
		expect(savedToken(paths, serverUrl)).toBeUndefined();
	});

	it('restores the terminal before exiting on a signal during the App confirmation', async () => {
		vi.spyOn(console, 'log').mockImplementation(() => {});
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		vi.spyOn(console, 'error').mockImplementation(() => {});
		const events: string[] = [];
		const input = Object.assign(new PassThrough(), {
			isTTY: true,
			setRawMode: (mode: boolean) => events.push(`raw ${mode}`),
		});
		const output = Object.assign(new PassThrough(), { isTTY: true });
		vi.spyOn(process, 'exit').mockImplementation(((code: number) => {
			events.push(`exit ${code}`);
		}) as typeof process.exit);
		const { fetch } = routedFetch({
			'GET https://bench.example/api/v1/auth/github': () =>
				json({ clientId: 'Iv1.other', appSlug: 'other-app' }),
			[OTHER_APP_URL]: otherApp(),
		});
		const listening = new Set(process.listeners('SIGINT'));
		const setup = setupCommand(
			paths,
			{ revokeAll: false },
			{
				...dependencies(fetch),
				defaults: { serverUrl: undefined, clientId: undefined },
				confirm: (question) => confirm(question, { input, output }),
			}
		);
		await vi.waitFor(() => expect(events).toContain('raw true'));
		for (const listener of process.listeners('SIGINT').filter((l) => !listening.has(l))) {
			(listener as (signal: NodeJS.Signals) => void)('SIGINT');
		}
		await expect(setup).resolves.toBe(1);
		expect(events.indexOf('raw false')).toBeGreaterThan(0);
		expect(events.indexOf('raw false')).toBeLessThan(events.indexOf('exit 130'));
		expect(process.listeners('SIGINT').filter((l) => !listening.has(l))).toEqual([]);
	});

	it('exits as cancelled, not declined, on Ctrl-C typed at a terminal prompt', async () => {
		vi.spyOn(console, 'error').mockImplementation(() => {});
		const events: string[] = [];
		const input = Object.assign(new PassThrough(), {
			isTTY: true,
			setRawMode: (mode: boolean) => events.push(`raw ${mode}`),
		});
		const output = Object.assign(new PassThrough(), { isTTY: true });
		vi.spyOn(process, 'exit').mockImplementation(((code: number) => {
			events.push(`exit ${code}`);
		}) as typeof process.exit);
		const asked = confirm('Authorize? ', { input, output });
		await vi.waitFor(() => expect(events).toContain('raw true'));
		input.write('\x03');
		await expect(asked).rejects.toThrow('Cancelled');
		expect(events.indexOf('raw false')).toBeGreaterThan(0);
		expect(events.indexOf('raw false')).toBeLessThan(events.indexOf('exit 130'));
	});

	it('treats input that ends before an answer as a decline', async () => {
		const ask = (input: PassThrough) =>
			confirm('Authorize? ', { input, output: new PassThrough() });
		const ended = new PassThrough();
		const declined = ask(ended);
		ended.end();
		await expect(declined).resolves.toBe(false);
		const answered = new PassThrough();
		const accepted = ask(answered);
		answered.end('y\n');
		await expect(accepted).resolves.toBe(true);
	});

	it('refuses --revoke-all without a terminal', async () => {
		const errors: string[] = [];
		vi.spyOn(console, 'error').mockImplementation((line) => errors.push(String(line)));
		const { fetch, calls } = routedFetch({});
		await expect(
			setupCommand(paths, { revokeAll: true }, { ...dependencies(fetch), interactive: false })
		).resolves.toBe(1);
		expect(calls).toEqual([]);
		expect(errors.join('\n')).toMatch(/--revoke-all needs a terminal/);
	});

	it('without a terminal, says it is reading stdin before it waits on it', async () => {
		const events: string[] = [];
		vi.spyOn(console, 'error').mockImplementation((line) => events.push(`error ${line}`));
		const { fetch, calls } = routedFetch({});
		const stdin: AsyncIterable<string> = {
			[Symbol.asyncIterator]: () => {
				events.push('read');
				return { next: async () => ({ done: true, value: undefined }) };
			},
		};
		await expect(
			setupCommand(
				paths,
				{ revokeAll: false },
				{ ...dependencies(fetch), interactive: false, stdin }
			)
		).resolves.toBe(1);
		expect(events).toEqual([
			'error Reading a submit token from stdin; run setup in a terminal to sign in through GitHub.',
			'read',
			'error No token on stdin.',
		]);
		expect(calls).toEqual([]);
	});
});
