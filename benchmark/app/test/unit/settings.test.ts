import { ApiError } from '../../lib/errors.ts';
import {
	assertSubmissionsOpen,
	githubAuthResponse,
	readSettings,
	requireGithubApp,
	SETTING_NAMES,
} from '../../lib/settings.ts';
import assert from 'node:assert';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

const app = {
	GITHUB_APP_CLIENT_ID: 'Iv1',
	GITHUB_APP_CLIENT_SECRET: 'secret',
	GITHUB_APP_PRIVATE_KEY: '-----BEGIN PRIVATE KEY-----',
	GITHUB_APP_INSTALLATION_ID: '42',
};

function settings(values: Record<string, string>) {
	return readSettings((name) => values[name]);
}

function refusedWith(code: string) {
	return (error: unknown) => error instanceof ApiError && error.code === code;
}

describe('readSettings', () => {
	test('defaults to closed submissions and the public GitHub and npm', () => {
		const read = settings({});
		assert.strictEqual(read.submissions, 'off');
		assert.strictEqual(read.githubApiUrl.href, 'https://api.github.com/');
		assert.strictEqual(read.npmRegistryUrl.href, 'https://registry.npmjs.org/');
		assert.strictEqual(read.githubApp, undefined);
		assert.strictEqual(read.githubAppSlug, undefined);
		assert.throws(() => requireGithubApp(read), refusedWith('not-configured'));
	});

	test('reads owners and base URLs', () => {
		const read = settings({
			...app,
			BENCH_SUBMISSIONS: 'owners',
			BENCH_OWNERS: ' 1, 22 ,',
			BENCH_NPM_REGISTRY_URL: 'http://127.0.0.1:9/registry',
		});
		assert.deepStrictEqual([...read.owners], [1, 22]);
		assert.strictEqual(read.npmRegistryUrl.href, 'http://127.0.0.1:9/registry/');
		assert.strictEqual(requireGithubApp(read).installationId, '42');
		assert.strictEqual(settings({ GITHUB_APP_SLUG: ' my-app ' }).githubAppSlug, 'my-app');
	});

	test('refuses malformed values', () => {
		const malformed: Record<string, string>[] = [
			{ BENCH_SUBMISSIONS: 'yes' },
			{ BENCH_OWNERS: 'alice' },
			{ BENCH_GITHUB_API_URL: 'ftp://example.com' },
			{ BENCH_NPM_REGISTRY_URL: 'not a url' },
			{ ...app, GITHUB_APP_INSTALLATION_ID: '4a' },
			{ GITHUB_APP_SLUG: 'My App' },
			{ GITHUB_APP_SLUG: '../app' },
		];
		for (const values of malformed) {
			assert.throws(() => settings(values), refusedWith('not-configured'), JSON.stringify(values));
		}
	});
});

describe('githubAuthResponse', () => {
	test('needs both the client id and the slug', () => {
		assert.deepStrictEqual(githubAuthResponse(settings({ ...app, GITHUB_APP_SLUG: 'my-app' })), {
			clientId: 'Iv1',
			appSlug: 'my-app',
		});
		assert.throws(() => githubAuthResponse(settings(app)), refusedWith('not-configured'));
		assert.throws(
			() => githubAuthResponse(settings({ GITHUB_APP_SLUG: 'my-app' })),
			refusedWith('not-configured')
		);
	});
});

describe('assertSubmissionsOpen', () => {
	test('off refuses everyone', () => {
		assert.throws(
			() => assertSubmissionsOpen(settings({ BENCH_OWNERS: '1' }), 1),
			refusedWith('submissions-closed')
		);
	});

	test('owners admits only owners', () => {
		const read = settings({ BENCH_SUBMISSIONS: 'owners', BENCH_OWNERS: '1' });
		assertSubmissionsOpen(read, 1);
		assert.throws(() => assertSubmissionsOpen(read, 2), refusedWith('submissions-closed'));
	});

	test('on admits everyone', () => {
		assertSubmissionsOpen(settings({ BENCH_SUBMISSIONS: 'on' }), 2);
	});
});

describe('config.yaml', () => {
	// The secrets view serves only declared names, so an undeclared setting would read as unset.
	test('declares every setting the app reads', () => {
		const config = readFileSync(new URL('../../config.yaml', import.meta.url), 'utf8');
		const env = config.slice(config.indexOf('\nenv:'));
		const declared = [...env.matchAll(/^ {2}([A-Z_]+):/gm)].map((match) => match[1]);
		assert.deepStrictEqual(declared.sort(), [...SETTING_NAMES].sort());
	});
});
