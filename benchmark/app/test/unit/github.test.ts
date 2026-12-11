import { UpstreamError } from '../../lib/errors.ts';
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
		github.calls.length = 0;
		github.outage = false;
		github.accounts.set(1, { id: 1, login: 'alice', membership: 'active' });
		github.accounts.set(2, { id: 2, login: 'bob', membership: 'pending' });
		github.accounts.set(3, { id: 3, login: 'carol', membership: 'none' });
	});

	// A distinct installation per client keeps the module's installation-token cache out of the way.
	function client(now?: () => number) {
		const app = {
			...GITHUB_APP,
			privateKey: github.privateKey,
			installationId: String(installationId++),
		};
		return createGithubClient({ apiUrl: new URL(github.url), app, now });
	}

	test('checks that this App issued a user token', async () => {
		github.userTokens.set('ghu_ours', { accountId: 1, clientId: GITHUB_APP.clientId });
		github.userTokens.set('ghu_foreign', { accountId: 1, clientId: 'Iv1other' });
		assert.deepStrictEqual(await client().checkUserToken('ghu_ours'), { id: 1, login: 'alice' });
		assert.strictEqual(await client().checkUserToken('ghu_foreign'), undefined);
		assert.strictEqual(await client().checkUserToken('ghu_unknown'), undefined);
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
		github.accounts.set(1, { id: 1, login: 'alice', membership: 'none' });
		github.accounts.set(9, { id: 9, login: 'alice', membership: 'active' });
		assert.deepStrictEqual(await client().membership(1), { login: 'alice', member: false });
	});

	test('reuses the installation token until five minutes before it expires', async () => {
		let now = Date.now();
		const cached = client(() => now);
		const mints = () => github.calls.filter((call) => call.endsWith('/access_tokens')).length;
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
});
