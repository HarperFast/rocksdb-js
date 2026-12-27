import { ApiError, UpstreamError } from '../../lib/errors.ts';
import { createGithubClient, mintAppJwt } from '../../lib/github.ts';
import { GITHUB_APP, type GithubMock, startGithubMock } from '../mocks.ts';
import assert from 'node:assert';
import { generateKeyPairSync, verify } from 'node:crypto';
import { after, before, beforeEach, describe, test } from 'node:test';

describe('mintAppJwt', () => {
	test('signs an RS256 JWT issued by the client id, backdated 60 s and valid under 10 minutes', () => {
		const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
		const jwt = mintAppJwt(
			'Iv1',
			privateKey.export({ type: 'pkcs8', format: 'pem' }).toString(),
			1_000_000
		);
		const [header, payload, signature] = jwt.split('.');
		assert.deepStrictEqual(JSON.parse(Buffer.from(header, 'base64url').toString()), {
			alg: 'RS256',
			typ: 'JWT',
		});
		assert.deepStrictEqual(JSON.parse(Buffer.from(payload, 'base64url').toString()), {
			iat: 940,
			exp: 1540,
			iss: 'Iv1',
		});
		assert.ok(
			verify(
				'sha256',
				Buffer.from(`${header}.${payload}`),
				publicKey,
				Buffer.from(signature, 'base64url')
			)
		);
	});
});

describe('GitHub client', () => {
	let github: GithubMock;
	let installationId = 1000;

	before(async () => {
		github = await startGithubMock();
	});

	after(() => github.close());

	beforeEach(() => {
		github.accounts.clear();
		github.userTokens.clear();
		github.revoked.length = 0;
		github.revokedInstallationTokens.clear();
		github.calls.length = 0;
		github.outage = false;
		github.accounts.set(1, { id: 1, login: 'alice', membership: 'active' });
		github.accounts.set(2, { id: 2, login: 'bob', membership: 'pending' });
		github.accounts.set(3, { id: 3, login: 'carol', membership: 'none' });
	});

	// A distinct installation per client keeps the module's installation-token cache out of the way.
	function client(now?: () => number, privateKey = github.privateKey) {
		const app = { ...GITHUB_APP, privateKey, installationId: String(installationId++) };
		return createGithubClient({ apiUrl: new URL(github.url), app, now });
	}

	const mints = () => github.calls.filter((call) => call.endsWith('/access_tokens')).length;

	test('checks that this App issued a user token', async () => {
		github.userTokens.set('ghu_ours', { accountId: 1, clientId: GITHUB_APP.clientId });
		github.userTokens.set('ghu_foreign', { accountId: 1, clientId: 'Iv1other' });
		assert.deepStrictEqual(await client().checkUserToken('ghu_ours'), { id: 1, login: 'alice' });
		assert.strictEqual(await client().checkUserToken('ghu_foreign'), undefined);
		assert.strictEqual(await client().checkUserToken('ghu_unknown'), undefined);
	});

	test('refuses a token check that does not name this App', async () => {
		for (const reportedApp of [undefined, null, 'app', { client_id: 'Iv1other' }, {}]) {
			github.userTokens.set('ghu_odd', {
				accountId: 1,
				clientId: GITHUB_APP.clientId,
				reportedApp,
			});
			assert.strictEqual(
				await client().checkUserToken('ghu_odd'),
				undefined,
				JSON.stringify(reportedApp)
			);
		}
	});

	test('revokes a user token', async () => {
		github.userTokens.set('ghu_ours', { accountId: 1, clientId: GITHUB_APP.clientId });
		await client().revokeUserToken('ghu_ours');
		assert.deepStrictEqual(github.revoked, ['ghu_ours']);
		await client().revokeUserToken('ghu_unknown');
	});

	test('a member is active with the same id; pending and absent are not', async () => {
		assert.deepStrictEqual(await client().membership(1), { login: 'alice', member: true });
		assert.deepStrictEqual(await client().membership(2), { login: 'bob', member: false });
		assert.deepStrictEqual(await client().membership(3), { login: 'carol', member: false });
		assert.deepStrictEqual(await client().membership(4), { login: undefined, member: false });
	});

	test('a login that now belongs to another account is not a member', async () => {
		// The mock resolves a login to its first holder, so the replacement goes in first.
		github.accounts.clear();
		github.accounts.set(9, { id: 9, login: 'alice', membership: 'active' });
		github.accounts.set(1, { id: 1, login: 'alice', membership: 'none' });
		assert.deepStrictEqual(await client().membership(1), { login: 'alice', member: false });
	});

	test('reuses the installation token until five minutes before it expires', async () => {
		let now = Date.now();
		const cached = client(() => now);
		await cached.membership(1);
		now += 54 * 60_000;
		await cached.membership(1);
		assert.strictEqual(mints(), 1);
		now += 2 * 60_000;
		await cached.membership(1);
		assert.strictEqual(mints(), 2);
	});

	test('fails closed on an outage', async () => {
		github.outage = true;
		await assert.rejects(client().membership(1), UpstreamError);
		await assert.rejects(client().checkUserToken('ghu_ours'), UpstreamError);
		await assert.rejects(client().revokeUserToken('ghu_ours'), UpstreamError);
	});

	test('callers waiting on a failed mint fail together rather than minting again in turn', async () => {
		const shared = client();
		github.outage = true;
		const results = await Promise.allSettled(Array.from({ length: 5 }, () => shared.membership(1)));
		assert.ok(results.every((result) => result.status === 'rejected'));
		assert.strictEqual(mints(), 1);
		github.outage = false;
		assert.deepStrictEqual(await shared.membership(1), { login: 'alice', member: true });
		assert.strictEqual(mints(), 2);
	});

	test('a refused installation token is replaced once and the lookup retried', async () => {
		const shared = client();
		await shared.membership(1);
		github.revokedInstallationTokens.add(github.installationTokens.at(-1)!);
		const results = await Promise.all(Array.from({ length: 3 }, () => shared.membership(1)));
		assert.ok(results.every((result) => result.member));
		assert.strictEqual(mints(), 2);
		await shared.membership(1);
		assert.strictEqual(mints(), 2);
	});

	test('a refused fresh installation token fails closed after one retry', async () => {
		const shared = client();
		await shared.membership(1);
		github.refuseInstallationTokens = true;
		try {
			await assert.rejects(shared.membership(1), UpstreamError);
			assert.strictEqual(mints(), 2);
		} finally {
			github.refuseInstallationTokens = false;
		}
	});

	test('an unusable private key is a configuration error', async () => {
		await assert.rejects(
			client(undefined, 'not a key').membership(1),
			(error) =>
				error instanceof ApiError && error.statusCode === 503 && error.code === 'not-configured'
		);
		assert.strictEqual(mints(), 0);
	});
});
