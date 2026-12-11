import { hideCommand } from '../src/commands/hide.ts';
import { type Paths, resolvePaths, saveCredentials, TOKEN_KEY, URL_KEY } from '../src/config.ts';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const serverUrl = 'https://bench.example/';
const runId = 'a'.repeat(64);

interface Call {
	method: string;
	url: string;
	authorization: string | undefined;
	body: string | undefined;
}

function fakeFetch(answer: (body: { hidden: boolean }) => Response): {
	fetch: typeof fetch;
	calls: Call[];
} {
	const calls: Call[] = [];
	const fetch = (async (url: URL, init: RequestInit) => {
		const headers = init.headers as Record<string, string>;
		calls.push({
			method: String(init.method),
			url: String(url),
			authorization: headers.authorization,
			body: init.body === undefined ? undefined : String(init.body),
		});
		return answer(JSON.parse(String(init.body)));
	}) as unknown as typeof fetch;
	return { fetch, calls };
}

const accepted = (body: { hidden: boolean }) =>
	new Response(JSON.stringify({ runId, hidden: body.hidden }), { status: 200 });

describe('hideCommand', () => {
	let dir: string;
	let paths: Paths;
	const savedEnv = { [TOKEN_KEY]: process.env[TOKEN_KEY], [URL_KEY]: process.env[URL_KEY] };

	beforeEach(() => {
		dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-hide-'));
		paths = resolvePaths({ XDG_CONFIG_HOME: dir, XDG_CACHE_HOME: dir }, 'linux', dir);
		delete process.env[TOKEN_KEY];
		process.env[URL_KEY] = serverUrl;
		saveCredentials(paths, 'rjsb_saved', serverUrl);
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

	it.each([
		['hides', true, /hidden/],
		['unhides', false, /visible/],
	])('%s a run with the saved token', async (_, hidden, printed) => {
		const output: string[] = [];
		vi.spyOn(console, 'log').mockImplementation((line) => output.push(String(line)));
		const { fetch, calls } = fakeFetch(accepted);
		await expect(hideCommand(runId, paths, hidden, fetch)).resolves.toBe(0);
		expect(calls).toEqual([
			{
				method: 'POST',
				url: `https://bench.example/api/v1/runs/${runId}/hidden`,
				authorization: 'Bearer rjsb_saved',
				body: JSON.stringify({ hidden }),
			},
		]);
		expect(output.join('\n')).toMatch(printed);
	});

	it('refuses a malformed run id without a request', async () => {
		vi.spyOn(console, 'error').mockImplementation(() => {});
		const { fetch, calls } = fakeFetch(accepted);
		await expect(hideCommand('../whoami', paths, true, fetch)).resolves.toBe(1);
		expect(calls).toEqual([]);
	});

	it("propagates the server's refusal", async () => {
		const { fetch } = fakeFetch(
			() =>
				new Response(
					JSON.stringify({ error: 'Only the submitter may hide a run', code: 'not-owner' }),
					{ status: 403 }
				)
		);
		await expect(hideCommand(runId, paths, true, fetch)).rejects.toThrow(/Only the submitter/);
	});
});
