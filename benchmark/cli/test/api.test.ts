import {
	ApiError,
	createToken,
	githubAuth,
	hideRun,
	request,
	revokeToken,
	runStatus,
	submitResult,
	whoami,
} from '../src/api.ts';
import type { Credentials } from '../src/config.ts';
import {
	MAX_STATUS_VERSIONS,
	RESPONSE_TOO_LARGE_CODE,
	TOO_MANY_RUNS_CODE,
	type RunSummary,
	type StatusQuery,
} from '../src/contract.ts';
import type { ResultDocument } from '../src/result.ts';
import { describe, expect, it } from 'vitest';

const credentials: Credentials = {
	serverUrl: new URL('https://bench.example'),
	token: 'secret',
	tokenWithheld: false,
	tokenFromEnv: false,
};

interface Call {
	url: string;
	method: string;
	authorization: string | undefined;
	body: string | undefined;
}

function fakeFetch(responses: Response[]): { fetch: typeof fetch; calls: Call[] } {
	const calls: Call[] = [];
	const fetch = (async (url: URL, init: RequestInit) => {
		const headers = init.headers as Record<string, string>;
		calls.push({
			url: String(url),
			method: String(init.method),
			authorization: headers.authorization,
			body: init.body === undefined ? undefined : String(init.body),
		});
		const response = responses.shift();
		if (!response) {
			throw new Error('unexpected request');
		}
		return response;
	}) as unknown as typeof fetch;
	return { fetch, calls };
}

const json = (body: unknown, status: number = 200) =>
	new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });
const redirect = (location: string, status: number = 307) =>
	new Response(null, { status, headers: { location } });

describe('request', () => {
	it('sends the bearer token on authenticated requests', async () => {
		const { fetch, calls } = fakeFetch([
			json({ login: 'octo', githubId: 1, member: true, tokenExpiresAt: null }),
		]);
		await expect(whoami(credentials, fetch)).resolves.toMatchObject({ login: 'octo' });
		expect(calls).toEqual([
			{
				url: 'https://bench.example/api/v1/whoami',
				method: 'GET',
				authorization: 'Bearer secret',
				body: undefined,
			},
		]);
	});

	it('does not send the token on public reads', async () => {
		const { fetch, calls } = fakeFetch([json({ releases: [{ version: '2.1.0', run: null }] })]);
		await runStatus(
			credentials,
			{ githubId: 7, versions: ['2.1.0'], runtime: 'node', mode: 'essential' },
			fetch
		);
		expect(calls[0].authorization).toBeUndefined();
		expect(calls[0].url).toBe(
			'https://bench.example/api/v1/status?githubId=7&versions=2.1.0&runtime=node&mode=essential'
		);
	});

	it('never replays a DELETE through a redirect that changes the method', async () => {
		const { fetch, calls } = fakeFetch([redirect('/elsewhere', 301)]);
		await expect(revokeToken(credentials, fetch)).rejects.toThrow(/Unfollowable/);
		expect(calls).toHaveLength(1);
	});

	it('follows a same-origin redirect', async () => {
		const { fetch, calls } = fakeFetch([
			redirect('/api/v1/runs/'),
			json({ runId: 'r1', duplicate: false }),
		]);
		await submitResult(credentials, {} as ResultDocument, fetch);
		expect(calls.map((call) => call.url)).toEqual([
			'https://bench.example/api/v1/runs',
			'https://bench.example/api/v1/runs/',
		]);
	});

	it('refuses a cross-origin redirect without sending the token there', async () => {
		const { fetch, calls } = fakeFetch([redirect('https://attacker.example/steal')]);
		await expect(whoami(credentials, fetch)).rejects.toThrow(/another origin/);
		expect(calls).toHaveLength(1);
	});

	it('stops after too many redirects', async () => {
		const { fetch } = fakeFetch(Array.from({ length: 5 }, () => redirect('/again')));
		await expect(whoami(credentials, fetch)).rejects.toThrow(/redirect/);
	});

	it('surfaces the server error message and code', async () => {
		const { fetch } = fakeFetch([json({ error: 'not a member', code: 'ERR_NOT_MEMBER' }, 403)]);
		const error = await whoami(credentials, fetch).catch((caught) => caught);
		expect(error).toBeInstanceOf(ApiError);
		expect(error).toMatchObject({ message: 'not a member', status: 403, code: 'ERR_NOT_MEMBER' });
	});

	it('explains a missing or withheld token before making a request', async () => {
		const { fetch, calls } = fakeFetch([]);
		await expect(
			request({ ...credentials, token: undefined }, '/x', {
				method: 'GET',
				authenticated: true,
				fetch,
			})
		).rejects.toThrow(/setup/);
		await expect(
			request({ ...credentials, token: undefined, tokenWithheld: true }, '/x', {
				method: 'GET',
				authenticated: true,
				fetch,
			})
		).rejects.toThrow(/different server/);
		expect(calls).toHaveLength(0);
	});

	it('never replays a POST through a redirect that changes the method', async () => {
		const { fetch, calls } = fakeFetch([redirect('/elsewhere', 302)]);
		await expect(submitResult(credentials, {} as ResultDocument, fetch)).rejects.toThrow(
			/Unfollowable/
		);
		expect(calls).toHaveLength(1);
	});

	it('reports a malformed redirect location as an ApiError', async () => {
		const { fetch } = fakeFetch([redirect('http://[bad')]);
		await expect(whoami(credentials, fetch)).rejects.toBeInstanceOf(ApiError);
	});
});

describe('success response validation', () => {
	const identity = { login: 'octo', githubId: 1, member: true, tokenExpiresAt: null };
	it.each([
		null,
		{},
		[[]],
		{ ...identity, member: 'false' },
		{ ...identity, login: '' },
		{ ...identity, githubId: '1' },
		{ ...identity, tokenExpiresAt: false },
	])('rejects a malformed identity: %j', async (value) => {
		const { fetch } = fakeFetch([json(value)]);
		await expect(whoami(credentials, fetch)).rejects.toThrow(/invalid success response/);
	});
	it.each([
		null,
		{},
		{ runId: 'r1' },
		{ runId: '', duplicate: false },
		{ runId: 'r1', duplicate: 'false' },
	])('rejects a malformed submission confirmation: %j', async (value) => {
		const { fetch } = fakeFetch([json(value)]);
		await expect(submitResult(credentials, {} as ResultDocument, fetch)).rejects.toThrow(
			/invalid success response/
		);
	});
	it('rejects an empty success body', async () => {
		const { fetch } = fakeFetch([new Response(null, { status: 204 })]);
		await expect(submitResult(credentials, {} as ResultDocument, fetch)).rejects.toThrow(
			/invalid success response/
		);
	});
});

const run: RunSummary = {
	runId: 'r1',
	login: 'octo',
	profileHash: 'p1',
	rocksdbJsVersion: '2.16.0',
	runtime: { name: 'node', version: '24.0.0' },
	suite: { version: '0.1.0', mode: 'full' },
	submittedAt: '2026-12-01T00:00:00Z',
	results: [{ id: 'a', workloadHash: 'h', status: 'skipped', reason: 'feature-missing:getMany' }],
};

describe('runStatus', () => {
	const query: StatusQuery = {
		githubId: 7,
		versions: ['2.15.0', '2.16.0'],
		runtime: 'node',
		runtimeMajor: 24,
		mode: 'essential',
		profileHash: 'p1',
	};

	it('sends every query field and returns the releases in order', async () => {
		const releases = [
			{ version: '2.15.0', run: null },
			{ version: '2.16.0', run },
		];
		const { fetch, calls } = fakeFetch([json({ releases })]);
		await expect(runStatus(credentials, query, fetch)).resolves.toEqual({ releases });
		const params = new URL(calls[0].url).searchParams;
		expect(Object.fromEntries(params)).toEqual({
			githubId: '7',
			versions: '2.15.0,2.16.0',
			runtime: 'node',
			runtimeMajor: '24',
			mode: 'essential',
			profileHash: 'p1',
		});
	});

	it('asks in batches of at most MAX_STATUS_VERSIONS and merges them', async () => {
		const versions = Array.from({ length: MAX_STATUS_VERSIONS + 1 }, (_, index) => `1.0.${index}`);
		const answer = (batch: string[]) =>
			json({ releases: batch.map((version) => ({ version, run: null })) });
		const { fetch, calls } = fakeFetch([
			answer(versions.slice(0, MAX_STATUS_VERSIONS)),
			answer(versions.slice(MAX_STATUS_VERSIONS)),
		]);
		const { releases } = await runStatus(credentials, { ...query, versions }, fetch);
		expect(releases.map((release) => release.version)).toEqual(versions);
		expect(calls).toHaveLength(2);
		expect(new URL(calls[0].url).searchParams.get('versions')!.split(',')).toHaveLength(
			MAX_STATUS_VERSIONS
		);
		expect(new URL(calls[1].url).searchParams.get('versions')).toBe(versions.at(-1));
	});

	it.each([RESPONSE_TOO_LARGE_CODE, TOO_MANY_RUNS_CODE])(
		'splits a batch the server refuses with %s',
		async (code) => {
			const tooLarge = () => json({ error: 'refused', code }, 422);
			const { fetch, calls } = fakeFetch([
				tooLarge(),
				json({ releases: [{ version: '2.15.0', run: null }] }),
				json({ releases: [{ version: '2.16.0', run }] }),
			]);
			const { releases } = await runStatus(credentials, query, fetch);
			expect(releases).toEqual([
				{ version: '2.15.0', run: null },
				{ version: '2.16.0', run },
			]);
			expect(calls.map((call) => new URL(call.url).searchParams.get('versions'))).toEqual([
				'2.15.0,2.16.0',
				'2.15.0',
				'2.16.0',
			]);
		}
	);

	it('fails when a single version is still too large', async () => {
		const { fetch } = fakeFetch([json({ error: 'too large', code: RESPONSE_TOO_LARGE_CODE }, 422)]);
		await expect(runStatus(credentials, { ...query, versions: ['2.16.0'] }, fetch)).rejects.toThrow(
			/too large/
		);
	});

	it('asks for a repeated version once and answers every requested position', async () => {
		const { fetch, calls } = fakeFetch([
			json({
				releases: [
					{ version: '2.15.0', run: null },
					{ version: '2.16.0', run },
				],
			}),
		]);
		const { releases } = await runStatus(
			credentials,
			{ ...query, versions: ['2.15.0', '2.16.0', '2.15.0', '2.16.0'] },
			fetch
		);
		expect(new URL(calls[0].url).searchParams.get('versions')).toBe('2.15.0,2.16.0');
		expect(releases).toEqual([
			{ version: '2.15.0', run: null },
			{ version: '2.16.0', run },
			{ version: '2.15.0', run: null },
			{ version: '2.16.0', run },
		]);
	});

	it('makes no request for no versions', async () => {
		const { fetch, calls } = fakeFetch([]);
		await expect(runStatus(credentials, { ...query, versions: [] }, fetch)).resolves.toEqual({
			releases: [],
		});
		expect(calls).toHaveLength(0);
	});

	it('refuses a version that is not a stable release before sending anything', async () => {
		const { fetch, calls } = fakeFetch([]);
		await expect(
			runStatus(credentials, { ...query, versions: ['2.16.0,2.15.0'] }, fetch)
		).rejects.toThrow(/stable/);
		expect(calls).toHaveLength(0);
	});

	it.each([
		['no releases', {}],
		['too few releases', { releases: [{ version: '2.15.0', run: null }] }],
		[
			'releases out of order',
			{
				releases: [
					{ version: '2.16.0', run: null },
					{ version: '2.15.0', run: null },
				],
			},
		],
		[
			'a missing run field',
			{ releases: [{ version: '2.15.0' }, { version: '2.16.0', run: null }] },
		],
		[
			'a malformed run',
			{
				releases: [
					{ version: '2.15.0', run: null },
					{ version: '2.16.0', run: { ...run, runtime: null } },
				],
			},
		],
		[
			'a skip without a reason',
			{
				releases: [
					{ version: '2.15.0', run: null },
					{
						version: '2.16.0',
						run: { ...run, results: [{ id: 'a', workloadHash: 'h', status: 'skipped' }] },
					},
				],
			},
		],
		[
			'a run of another release',
			{
				releases: [
					{ version: '2.15.0', run },
					{ version: '2.16.0', run: null },
				],
			},
		],
		[
			'a run on another runtime major',
			{
				releases: [
					{ version: '2.15.0', run: null },
					{ version: '2.16.0', run: { ...run, runtime: { name: 'node', version: '22.18.0' } } },
				],
			},
		],
		[
			'a run on another profile',
			{
				releases: [
					{ version: '2.15.0', run: null },
					{ version: '2.16.0', run: { ...run, profileHash: 'p2' } },
				],
			},
		],
	])('rejects %s', async (_, value) => {
		const { fetch } = fakeFetch([json(value)]);
		await expect(runStatus(credentials, query, fetch)).rejects.toThrow(/invalid success response/);
	});
});

describe('tokens', () => {
	const issued = {
		token: `rjsb_${'A'.repeat(43)}`,
		expiresAt: '2027-03-01T00:00:00Z',
		login: 'octo',
		githubId: 7,
	};

	it('reads the GitHub client id and App slug without a token', async () => {
		const auth = { clientId: 'Iv23liABC', appSlug: 'my-app' };
		const { fetch, calls } = fakeFetch([json(auth)]);
		await expect(githubAuth(credentials, fetch)).resolves.toEqual(auth);
		expect(calls[0]).toMatchObject({
			url: 'https://bench.example/api/v1/auth/github',
			authorization: undefined,
		});
	});

	it.each([
		{},
		{ clientId: '', appSlug: 'my-app' },
		{ clientId: 'a b', appSlug: 'my-app' },
		{ clientId: 'Iv1' },
		{ clientId: 'Iv1', appSlug: '../users/octo' },
		{ clientId: 'Iv1', appSlug: 'My App' },
	])('rejects a malformed client id or App slug: %j', async (value) => {
		const { fetch } = fakeFetch([json(value)]);
		await expect(githubAuth(credentials, fetch)).rejects.toThrow(/invalid success response/);
	});

	it('exchanges a GitHub token without sending the saved one', async () => {
		const { fetch, calls } = fakeFetch([json(issued)]);
		await expect(
			createToken(credentials, { githubToken: 'ghu_x', name: 'host' }, fetch)
		).resolves.toEqual(issued);
		expect(calls[0]).toEqual({
			url: 'https://bench.example/api/v1/tokens',
			method: 'POST',
			authorization: undefined,
			body: JSON.stringify({ githubToken: 'ghu_x', name: 'host' }),
		});
	});

	it.each([
		{ ...issued, token: 'ghu_notours' },
		{ ...issued, token: 'rjsb_' },
		{ ...issued, token: 'rjsb_abc' },
		{ ...issued, token: `rjsb_${'A'.repeat(42)}\n` },
		{ ...issued, token: `rjsb_${'A'.repeat(44)}` },
		{ ...issued, expiresAt: 'soon' },
		{ ...issued, githubId: 0 },
		{ ...issued, login: '' },
	])('rejects a malformed token response: %j', async (value) => {
		const { fetch } = fakeFetch([json(value)]);
		await expect(
			createToken(credentials, { githubToken: 'ghu_x', name: 'host' }, fetch)
		).rejects.toThrow(/invalid success response/);
	});

	it('revokes the token it is given, authenticated with that token', async () => {
		const { fetch, calls } = fakeFetch([new Response(null, { status: 204 })]);
		await revokeToken({ ...credentials, token: 'rjsb_old' }, fetch);
		expect(calls).toEqual([
			{
				url: 'https://bench.example/api/v1/tokens/current',
				method: 'DELETE',
				authorization: 'Bearer rjsb_old',
				body: undefined,
			},
		]);
	});
});

describe('hideRun', () => {
	it('posts to the run and checks the answer names it', async () => {
		const { fetch, calls } = fakeFetch([json({ runId: 'r/1', hidden: true })]);
		await expect(hideRun(credentials, 'r/1', true, fetch)).resolves.toEqual({
			runId: 'r/1',
			hidden: true,
		});
		expect(calls[0]).toEqual({
			url: 'https://bench.example/api/v1/runs/r%2F1/hidden',
			method: 'POST',
			authorization: 'Bearer secret',
			body: JSON.stringify({ hidden: true }),
		});
	});

	it('rejects an answer for another run or state', async () => {
		const { fetch } = fakeFetch([json({ runId: 'r2', hidden: true })]);
		await expect(hideRun(credentials, 'r1', true, fetch)).rejects.toThrow(
			/invalid success response/
		);
	});
});
