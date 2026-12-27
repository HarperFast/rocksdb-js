import { deviceFlowToken, githubApp, githubUser } from '../src/github.ts';
import { describe, expect, it } from 'vitest';

interface Call {
	url: string;
	body: URLSearchParams;
}

function fakeFetch(responses: Array<Response | Error>): { fetch: typeof fetch; calls: Call[] } {
	const calls: Call[] = [];
	const fetch = (async (url: string, init: RequestInit) => {
		calls.push({ url: String(url), body: new URLSearchParams(String(init.body ?? '')) });
		const response = responses.shift();
		if (!response) {
			throw new Error('unexpected request');
		}
		if (response instanceof Error) {
			throw response;
		}
		return response;
	}) as unknown as typeof fetch;
	return { fetch, calls };
}

const json = (body: unknown, status: number = 200, headers: Record<string, string> = {}) =>
	new Response(JSON.stringify(body), { status, headers });

const deviceCode = (overrides: Record<string, unknown> = {}) =>
	json({
		device_code: 'dc',
		user_code: 'ABCD-1234',
		verification_uri: 'https://github.com/login/device',
		expires_in: 900,
		interval: 5,
		...overrides,
	});

/** A clock that advances only when the flow waits, so no test sleeps. */
function fakeClock() {
	const clock = { now: 0, waits: [] as number[] };
	return {
		clock,
		delay: async (ms: number) => {
			clock.waits.push(ms);
			clock.now += ms;
		},
		now: () => clock.now,
	};
}

describe('deviceFlowToken', () => {
	it('shows the code, polls while authorization is pending, and returns the token', async () => {
		const { fetch, calls } = fakeFetch([
			deviceCode(),
			json({ error: 'authorization_pending' }),
			json({ access_token: 'ghu_token', token_type: 'bearer', refresh_token: 'ghr_x' }),
		]);
		const { clock, delay, now } = fakeClock();
		const shown: unknown[] = [];
		await expect(
			deviceFlowToken('Iv1.client', { fetch, delay, now, onCode: (code) => shown.push(code) })
		).resolves.toBe('ghu_token');
		expect(shown).toEqual([
			{ userCode: 'ABCD-1234', verificationUri: 'https://github.com/login/device' },
		]);
		expect(clock.waits).toEqual([5000, 5000]);
		expect(calls.map((call) => call.url)).toEqual([
			'https://github.com/login/device/code',
			'https://github.com/login/oauth/access_token',
			'https://github.com/login/oauth/access_token',
		]);
		expect(Object.fromEntries(calls[0].body)).toEqual({ client_id: 'Iv1.client' });
		expect(Object.fromEntries(calls[1].body)).toEqual({
			client_id: 'Iv1.client',
			device_code: 'dc',
			grant_type: 'urn:ietf:params:oauth:grant-type:device_code',
		});
	});

	it('adds five seconds to the interval on slow_down', async () => {
		const { fetch } = fakeFetch([
			deviceCode(),
			json({ error: 'slow_down' }),
			json({ error: 'slow_down', interval: 20 }),
			json({ access_token: 'ghu_token' }),
		]);
		const { clock, delay, now } = fakeClock();
		await deviceFlowToken('c', { fetch, delay, now, onCode: () => {} });
		expect(clock.waits).toEqual([5000, 10_000, 20_000]);
	});

	it('keeps polling with a longer interval when a poll fails or is not JSON', async () => {
		const { fetch } = fakeFetch([
			deviceCode(),
			new TypeError('fetch failed'),
			new Response('<html>Bad gateway</html>', { status: 502 }),
			json({ error: 'authorization_pending' }),
			json({ access_token: 'ghu_token' }),
		]);
		const { clock, delay, now } = fakeClock();
		const events: string[] = [];
		await expect(
			deviceFlowToken('c', {
				fetch,
				delay,
				now,
				onCode: () => {},
				onPollFailure: (error) => events.push(error.message),
				onPollRecovery: () => events.push('recovered'),
			})
		).resolves.toBe('ghu_token');
		// Back to the base interval once a poll gets through; one report per run of failures.
		expect(clock.waits).toEqual([5000, 10_000, 20_000, 5000]);
		expect(events).toEqual(['fetch failed', 'recovered']);
	});

	it('retries a 5xx or 429 even when its body is JSON with an error field', async () => {
		const { fetch } = fakeFetch([
			deviceCode(),
			json({ error: 'server_error' }, 503),
			json({ error: 'rate_limited' }, 429),
			json({ access_token: 'ghu_token' }),
		]);
		const { clock, delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).resolves.toBe(
			'ghu_token'
		);
		expect(clock.waits).toEqual([5000, 10_000, 20_000]);
	});

	it('waits at least as long as a 429 Retry-After asks', async () => {
		const { fetch } = fakeFetch([
			deviceCode(),
			json({ error: 'rate_limited' }, 429, { 'retry-after': '30' }),
			json({ access_token: 'ghu_token' }),
		]);
		const { clock, delay, now } = fakeClock();
		await deviceFlowToken('c', { fetch, delay, now, onCode: () => {} });
		expect(clock.waits).toEqual([5000, 30_000]);
	});

	it('accepts a Retry-After given as an HTTP date', async () => {
		const { fetch } = fakeFetch([
			deviceCode(),
			json({ error: 'rate_limited' }, 429, {
				'retry-after': new Date(5000 + 60_000).toUTCString(),
			}),
			json({ access_token: 'ghu_token' }),
		]);
		const { clock, delay, now } = fakeClock();
		await deviceFlowToken('c', { fetch, delay, now, onCode: () => {} });
		expect(clock.waits).toEqual([5000, 60_000]);
	});

	it('treats an OAuth error on a status other than 200 or 400 as a refusal', async () => {
		const { fetch, calls } = fakeFetch([
			deviceCode(),
			json({ error: 'authorization_pending' }, 403),
		]);
		const { delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
			/HTTP 403/
		);
		expect(calls).toHaveLength(2);
	});

	it.each([202, 204, 203])(
		'treats an OAuth error on HTTP %i as a refusal rather than another poll',
		async (status) => {
			const { fetch, calls } = fakeFetch([
				deviceCode(),
				status === 204
					? new Response(null, { status })
					: json({ error: 'authorization_pending' }, status),
			]);
			const { delay, now } = fakeClock();
			await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
				new RegExp(`HTTP ${status}`)
			);
			expect(calls).toHaveLength(2);
		}
	);

	it('retries a rate-limited 403 after the time GitHub names', async () => {
		const { fetch } = fakeFetch([
			deviceCode(),
			json({ message: 'API rate limit exceeded' }, 403, {
				'x-ratelimit-remaining': '0',
				'x-ratelimit-reset': String((5000 + 45_000) / 1000),
			}),
			json({ message: 'secondary rate limit' }, 403, { 'retry-after': '20' }),
			json({ access_token: 'ghu_token' }),
		]);
		const { clock, delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).resolves.toBe(
			'ghu_token'
		);
		expect(clock.waits).toEqual([5000, 45_000, 20_000]);
	});

	it('ends without another poll when a Retry-After outlasts the code', async () => {
		const { fetch, calls } = fakeFetch([
			deviceCode({ expires_in: 60 }),
			json({ error: 'rate_limited' }, 429, { 'retry-after': '120' }),
		]);
		const { clock, delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
			'Could not reach GitHub before the code expired: GitHub returned HTTP 429'
		);
		expect(clock.waits).toEqual([5000]);
		expect(calls).toHaveLength(2);
	});

	it('stops on a 4xx that is not an OAuth error', async () => {
		const { fetch, calls } = fakeFetch([deviceCode(), json({ message: 'Forbidden' }, 403)]);
		const { delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
			/unexpected response \(HTTP 403\)/
		);
		expect(calls).toHaveLength(2);
	});

	it('shortens a backed-off wait to leave one poll before the code expires', async () => {
		const { fetch, calls } = fakeFetch([
			deviceCode({ expires_in: 100 }),
			...Array.from({ length: 4 }, () => new TypeError('fetch failed')),
			json({ access_token: 'ghu_token' }),
		]);
		const { clock, delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).resolves.toBe(
			'ghu_token'
		);
		// 75 s in, 25 s remain: wait 20 s rather than the 60 s backoff, then poll at 95 s.
		expect(clock.waits).toEqual([5000, 10_000, 20_000, 40_000, 20_000]);
		expect(calls).toHaveLength(6);
	});

	it('caps the backoff and reports the last failure once the code expires', async () => {
		const { fetch, calls } = fakeFetch([
			deviceCode({ expires_in: 200 }),
			...Array.from({ length: 8 }, () => new TypeError('fetch failed')),
		]);
		const { clock, delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
			'Could not reach GitHub before the code expired: fetch failed'
		);
		// The last wait ends at expiry rather than sleeping the whole capped interval past it.
		expect(clock.waits).toEqual([5000, 10_000, 20_000, 40_000, 60_000, 60_000, 5000]);
		expect(calls).toHaveLength(7);
	});

	it('stops when the user declines', async () => {
		const { fetch } = fakeFetch([deviceCode(), json({ error: 'access_denied' })]);
		const { delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
			/declined/
		);
	});

	it('stops when GitHub reports the code expired', async () => {
		const { fetch } = fakeFetch([deviceCode(), json({ error: 'expired_token' })]);
		const { delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
			/expired/
		);
	});

	it('stops at expires_in without polling past it', async () => {
		const { fetch, calls } = fakeFetch([
			deviceCode({ expires_in: 12 }),
			json({ error: 'authorization_pending' }),
			json({ error: 'authorization_pending' }),
		]);
		const { delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
			/expired/
		);
		// Polled at 5 s and 10 s; the third wait ends at the 12 s lifetime.
		expect(calls).toHaveLength(3);
	});

	it('does not poll again when the clock steps back during the last wait', async () => {
		const { fetch, calls } = fakeFetch([
			deviceCode({ expires_in: 8 }),
			json({ error: 'authorization_pending' }),
			json({ error: 'authorization_pending' }),
		]);
		const { clock, delay, now } = fakeClock();
		const stepBack = async (ms: number) => {
			await delay(ms);
			if (clock.waits.length === 2) {
				clock.now -= 1000;
			}
		};
		await expect(
			deviceFlowToken('c', { fetch, delay: stepBack, now, onCode: () => {} })
		).rejects.toThrow(/expired/);
		expect(calls).toHaveLength(2);
	});

	it('reports any other error with its description', async () => {
		const { fetch } = fakeFetch([
			deviceCode(),
			json({ error: 'device_flow_disabled', error_description: 'Device flow is off' }),
		]);
		const { delay, now } = fakeClock();
		await expect(deviceFlowToken('c', { fetch, delay, now, onCode: () => {} })).rejects.toThrow(
			/Device flow is off/
		);
	});

	it('rejects a refused or malformed device code before showing anything', async () => {
		for (const response of [
			json({ error: 'unauthorized_client' }),
			deviceCode({ user_code: '' }),
			deviceCode({ expires_in: 0 }),
			new Response('<html>', { status: 502 }),
		]) {
			const { fetch } = fakeFetch([response]);
			let shown = false;
			await expect(
				deviceFlowToken('c', { fetch, ...fakeClock(), onCode: () => (shown = true) })
			).rejects.toThrow(/GitHub/);
			expect(shown).toBe(false);
		}
	});
});

describe('githubUser', () => {
	it('resolves a login to its numeric id', async () => {
		const { fetch, calls } = fakeFetch([json({ login: 'Octo', id: 583231 })]);
		await expect(githubUser('octo', fetch)).resolves.toEqual({ login: 'Octo', id: 583231 });
		expect(calls[0].url).toBe('https://api.github.com/users/octo');
	});

	it('refuses something that is not a login before asking GitHub', async () => {
		const { fetch, calls } = fakeFetch([]);
		for (const login of ['', '../orgs/x', 'a b', '-lead', 'x'.repeat(40)]) {
			await expect(githubUser(login, fetch)).rejects.toThrow(/Not a GitHub login/);
		}
		expect(calls).toHaveLength(0);
	});

	it('explains an unknown user and an exhausted rate limit', async () => {
		const { fetch } = fakeFetch([
			json({ message: 'Not Found' }, 404),
			json({ message: 'API rate limit exceeded' }, 403, {
				'x-ratelimit-remaining': '0',
				'x-ratelimit-reset': '1800000000',
			}),
			json({}, 429),
			json({ message: 'Server Error' }, 500),
			json({ login: 'octo', id: '1' }),
		]);
		await expect(githubUser('octo', fetch)).rejects.toThrow(/no user octo/);
		await expect(githubUser('octo', fetch)).rejects.toThrow(
			/rate limit.*after 2027-01-15T08:00:00.000Z/
		);
		await expect(githubUser('octo', fetch)).rejects.toThrow(/rate limit/);
		await expect(githubUser('octo', fetch)).rejects.toThrow(/HTTP 500/);
		await expect(githubUser('octo', fetch)).rejects.toThrow(/invalid user/);
	});
});

describe('githubApp', () => {
	it("reads an App's name, owner and permissions", async () => {
		const { fetch, calls } = fakeFetch([
			json({
				slug: 'my-app',
				name: 'My App',
				client_id: 'Iv23liABC',
				owner: { login: 'HarperFast' },
				permissions: { members: 'read', metadata: 'read' },
			}),
		]);
		await expect(githubApp('my-app', fetch)).resolves.toEqual({
			slug: 'my-app',
			name: 'My App',
			clientId: 'Iv23liABC',
			owner: 'HarperFast',
			permissions: { members: 'read', metadata: 'read' },
		});
		expect(calls[0].url).toBe('https://api.github.com/apps/my-app');
	});

	it('refuses something that is not a slug before asking GitHub', async () => {
		const { fetch, calls } = fakeFetch([]);
		for (const slug of ['', '../users/octo', 'My App', '-lead']) {
			await expect(githubApp(slug, fetch)).rejects.toThrow(/Not a GitHub App slug/);
		}
		expect(calls).toHaveLength(0);
	});

	it('explains an unknown App and an invalid answer', async () => {
		const { fetch } = fakeFetch([
			json({ message: 'Not Found' }, 404),
			json({ name: 'My App', permissions: {} }),
		]);
		await expect(githubApp('my-app', fetch)).rejects.toThrow(/no public App my-app/);
		await expect(githubApp('my-app', fetch)).rejects.toThrow(/invalid App/);
	});
});
