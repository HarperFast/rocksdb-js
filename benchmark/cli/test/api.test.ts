import { ApiError, listRuns, request, submitResult, whoami } from '../src/api.ts';
import type { Credentials } from '../src/config.ts';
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
}

function fakeFetch(responses: Response[]): { fetch: typeof fetch; calls: Call[] } {
	const calls: Call[] = [];
	const fetch = (async (url: URL, init: RequestInit) => {
		const headers = init.headers as Record<string, string>;
		calls.push({
			url: String(url),
			method: String(init.method),
			authorization: headers.authorization,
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
			{ url: 'https://bench.example/api/v1/whoami', method: 'GET', authorization: 'Bearer secret' },
		]);
	});

	it('does not send the token on public reads', async () => {
		const { fetch, calls } = fakeFetch([json({ runs: [] })]);
		await listRuns(credentials, { login: 'octo', runtime: 'node' }, fetch);
		expect(calls[0].authorization).toBeUndefined();
		expect(calls[0].url).toBe('https://bench.example/api/v1/runs?login=octo&runtime=node');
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
	const run = {
		runId: 'r1',
		login: 'octo',
		profileHash: 'p1',
		rocksdbJsVersion: '2.16.0',
		runtime: { name: 'node', version: '24.0.0' },
		suite: { version: '0.1.0', mode: 'full' },
		submittedAt: '2026-12-01T00:00:00Z',
		results: [{ id: 'a', workloadHash: 'h', status: 'skipped', reason: 'feature-missing:getMany' }],
	};
	it('accepts a complete run summary', async () => {
		const { fetch } = fakeFetch([json({ runs: [run] })]);
		await expect(listRuns(credentials, { login: 'octo' }, fetch)).resolves.toEqual({ runs: [run] });
	});
	it.each([
		null,
		{},
		{ runs: {} },
		{ runs: [null] },
		{ runs: [{ ...run, runtime: null }] },
		{ runs: [{ ...run, results: [{ id: 'a', workloadHash: 'h', status: 'skipped' }] }] },
	])('rejects a malformed runs listing: %j', async (value) => {
		const { fetch } = fakeFetch([json(value)]);
		await expect(listRuns(credentials, { login: 'octo' }, fetch)).rejects.toThrow(
			/invalid success response/
		);
	});
});
