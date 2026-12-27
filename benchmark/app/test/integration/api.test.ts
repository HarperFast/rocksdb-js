import { DASHBOARD_ROUTES } from '../../lib/dashboard.ts';
import { runRecord } from '../../lib/runs.ts';
import { MAX_STATUS_REQUEST_ROWS } from '../../lib/status.ts';
import { hashToken, SUBMIT_TOKENS_DISABLED } from '../../lib/tokens.ts';
import { ROUTES, TOKEN_LIMIT_CODE } from '../../shared/contract.ts';
import { computeProfileHash } from '../../shared/rules.ts';
import { hash, resultDocument } from '../fixtures.ts';
import {
	Barrier,
	GITHUB_APP,
	type GithubMock,
	type NpmMock,
	startGithubMock,
	startNpmMock,
} from '../mocks.ts';
import { MAX_BODY_BYTES, restartSite, type SiteOptions, startSite } from './site.ts';
import { type ContextWithHarper, teardownHarper } from '@harperfast/integration-testing';
import assert from 'node:assert';
import { randomBytes } from 'node:crypto';
import { request as httpRequest } from 'node:http';
import { after, before, suite, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';

const ALICE = 1;
const BOB = 2;
const CAROL = 3;
const DAVE = 4;
const ERIN = 5;
const FRANK = 6;

interface ApiResult {
	status: number;
	body: any;
}

suite('results API', (suiteContext) => {
	const ctx = suiteContext as ContextWithHarper;
	let github: GithubMock;
	let npm: NpmMock;
	let options: SiteOptions;
	const tokens = new Map<number, string>();
	let aliceRunId: string;
	// Every per-address exchange counts against one hourly quota, so the cap is filled only once.
	let erinTokens: string[] = [];

	before(async () => {
		github = await startGithubMock();
		npm = await startNpmMock();
		github.accounts.set(ALICE, { id: ALICE, login: 'alice', membership: 'active' });
		github.accounts.set(BOB, { id: BOB, login: 'bob', membership: 'active' });
		github.accounts.set(CAROL, { id: CAROL, login: 'carol', membership: 'active' });
		github.accounts.set(DAVE, { id: DAVE, login: 'dave', membership: 'none' });
		github.accounts.set(ERIN, { id: ERIN, login: 'erin', membership: 'active' });
		options = { github, npm, submissions: 'owners', owners: [ALICE, BOB, ERIN] };
		await startSite(ctx, options);
	});

	after(async () => {
		await teardownHarper(ctx);
		await github?.close();
		await npm?.close();
	});

	async function api(
		method: string,
		path: string,
		request: { token?: string; body?: unknown; raw?: string; contentType?: string } = {}
	): Promise<ApiResult> {
		const headers: Record<string, string> = {};
		if (request.token) {
			headers.authorization = `Bearer ${request.token}`;
		}
		let body: string | undefined;
		if (request.body !== undefined || request.raw !== undefined) {
			headers['content-type'] = request.contentType ?? 'application/json';
			body = request.raw ?? JSON.stringify(request.body);
		}
		const response = await fetch(new URL(path, ctx.harper.httpURL), { method, headers, body });
		const text = await response.text();
		return { status: response.status, body: text ? JSON.parse(text) : undefined };
	}

	async function operation(body: object): Promise<any> {
		const { username, password } = ctx.harper.admin;
		const response = await fetch(ctx.harper.operationsAPIURL, {
			method: 'POST',
			headers: {
				'content-type': 'application/json',
				authorization: `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}`,
			},
			body: JSON.stringify(body),
		});
		assert.strictEqual(response.status, 200, await response.clone().text());
		return response.json();
	}

	function deviceFlowToken(accountId: number, clientId = GITHUB_APP.clientId): string {
		const token = `ghu_${randomBytes(18).toString('hex')}`;
		github.userTokens.set(token, { accountId, clientId });
		return token;
	}

	async function exchange(
		accountId: number,
		githubToken = deviceFlowToken(accountId),
		revokeExisting?: boolean
	): Promise<ApiResult> {
		return api('POST', ROUTES.tokens, {
			body: { githubToken, name: `machine-${accountId}`, revokeExisting },
		});
	}

	async function issue(accountId: number): Promise<string> {
		const response = await exchange(accountId);
		assert.strictEqual(response.status, 201, JSON.stringify(response.body));
		return response.body.token;
	}

	function status(githubId: number, extra: Record<string, string> = {}) {
		const query = new URLSearchParams({
			githubId: String(githubId),
			versions: '2.16.1,2.15.0',
			runtime: 'node',
			mode: 'essential',
			...extra,
		});
		return api('GET', `${ROUTES.status}?${query}`);
	}

	const hidePath = (runId: string) => ROUTES.runHidden.replace('{runId}', runId);

	async function tokenRecord(token: string): Promise<any> {
		const [record] = await operation({
			operation: 'search_by_hash',
			database: 'data',
			table: 'Token',
			hash_values: [hashToken(token)],
			get_attributes: ['*'],
		});
		return record;
	}

	async function rateLimitKeys(): Promise<string[]> {
		const rows = await operation({
			operation: 'search_by_value',
			database: 'data',
			table: 'RateLimit',
			attribute: 'id',
			value: '*',
			get_attributes: ['id'],
		});
		return rows.map((row: { id: string }) => row.id);
	}

	/** Polls `check` until it holds, failing after `timeoutMs`. */
	async function eventually(check: () => Promise<boolean>, what: string, timeoutMs = 10_000) {
		const deadline = Date.now() + timeoutMs;
		while (!(await check())) {
			if (Date.now() > deadline) {
				assert.fail(`timed out waiting until ${what}`);
			}
			await sleep(100);
		}
	}

	async function storedRuns(githubId: number): Promise<any[]> {
		return operation({
			operation: 'search_by_value',
			database: 'data',
			table: 'Run',
			attribute: 'githubId',
			value: githubId,
			get_attributes: ['*'],
		});
	}

	test('loopback requests are not authorized as the super user', async () => {
		const response = await fetch(ctx.harper.operationsAPIURL, {
			method: 'POST',
			headers: { 'content-type': 'application/json' },
			body: JSON.stringify({ operation: 'describe_all' }),
		});
		assert.strictEqual(response.status, 401);
	});

	test('anonymous status works', async () => {
		const response = await status(ALICE);
		assert.deepStrictEqual(response, {
			status: 200,
			body: {
				releases: [
					{ version: '2.16.1', run: null },
					{ version: '2.15.0', run: null },
				],
			},
		});
	});

	test('status refuses repeated versions and meters each client address', async () => {
		const repeated = await status(ALICE, { versions: '2.16.1,2.15.0,2.16.1' });
		assert.strictEqual(repeated.status, 400);
		assert.strictEqual(repeated.body.code, 'invalid-request');
		const keys = await rateLimitKeys();
		assert.ok(
			keys.some((key) => /^status-address:[0-9a-f.:/]+:\d+$/.test(key)),
			JSON.stringify(keys)
		);
	});

	test('anonymous writes and reads of the account are refused', async () => {
		for (const [method, path] of [
			['GET', ROUTES.whoami],
			['POST', ROUTES.runs],
			['POST', hidePath('a'.repeat(64))],
			['DELETE', ROUTES.currentToken],
		]) {
			const response = await api(method, path, method === 'POST' ? { body: { hidden: true } } : {});
			assert.strictEqual(response.status, 401, `${method} ${path}`);
			assert.strictEqual(response.body.code, 'unauthorized', `${method} ${path}`);
		}
		const unknown = await api('GET', ROUTES.whoami, { token: `rjsb_${'a'.repeat(43)}` });
		assert.strictEqual(unknown.status, 401);
	});

	test('the device-flow client id and App slug are public', async () => {
		assert.deepStrictEqual(await api('GET', ROUTES.githubAuth), {
			status: 200,
			body: { clientId: GITHUB_APP.clientId, appSlug: GITHUB_APP.slug },
		});
	});

	test('a member exchanges a device-flow token once, and it is revoked at GitHub', async () => {
		const githubToken = deviceFlowToken(ALICE);
		const response = await exchange(ALICE, githubToken);
		assert.strictEqual(response.status, 201, JSON.stringify(response.body));
		assert.strictEqual(response.body.login, 'alice');
		assert.strictEqual(response.body.githubId, ALICE);
		assert.ok(github.revoked.includes(githubToken));
		tokens.set(ALICE, response.body.token);

		const whoami = await api('GET', ROUTES.whoami, { token: response.body.token });
		assert.deepStrictEqual(whoami, {
			status: 200,
			body: {
				login: 'alice',
				githubId: ALICE,
				member: true,
				tokenExpiresAt: response.body.expiresAt,
			},
		});

		const replay = await exchange(ALICE, githubToken);
		assert.strictEqual(replay.status, 409);
		assert.strictEqual(replay.body.code, 'token-reused');
		assert.ok(
			(await rateLimitKeys()).some((key) => /^exchange-address:[0-9a-f.:/]+:\d+$/.test(key))
		);
	});

	test("another App's user token is refused by the exchange", async () => {
		const foreign = deviceFlowToken(BOB, 'Iv23liOtherApp');
		const response = await exchange(BOB, foreign);
		assert.strictEqual(response.status, 401);
		assert.strictEqual(response.body.code, 'github-token-invalid');
		assert.ok(!github.revoked.includes(foreign));
	});

	test('a non-member is refused a token, and its GitHub token is still revoked', async () => {
		const githubToken = deviceFlowToken(DAVE);
		const response = await exchange(DAVE, githubToken);
		assert.strictEqual(response.status, 403);
		assert.strictEqual(response.body.code, 'not-a-member');
		assert.ok(github.revoked.includes(githubToken));
	});

	test('a verified run is stored by the permissionless submitter user', async () => {
		const response = await api('POST', ROUTES.runs, {
			token: tokens.get(ALICE),
			body: resultDocument(),
		});
		assert.strictEqual(response.status, 201, JSON.stringify(response.body));
		assert.strictEqual(response.body.duplicate, false);
		aliceRunId = response.body.runId;
		const [stored] = await storedRuns(ALICE);
		assert.strictEqual(stored.id, aliceRunId);
		assert.strictEqual(stored.login, 'alice');
		const [document] = await operation({
			operation: 'search_by_hash',
			database: 'data',
			table: 'RunDocument',
			hash_values: [aliceRunId],
			get_attributes: ['*'],
		});
		assert.deepStrictEqual(document.document, resultDocument());
	});

	test('the same user replaying a document gets a duplicate; another user gets a new run', async () => {
		const replay = await api('POST', ROUTES.runs, {
			token: tokens.get(ALICE),
			body: resultDocument(),
		});
		assert.deepStrictEqual(replay, { status: 200, body: { runId: aliceRunId, duplicate: true } });
		assert.strictEqual((await storedRuns(ALICE)).length, 1);

		tokens.set(BOB, await issue(BOB));
		const crossUser = await api('POST', ROUTES.runs, {
			token: tokens.get(BOB),
			body: resultDocument(),
		});
		assert.strictEqual(crossUser.status, 201, JSON.stringify(crossUser.body));
		assert.notStrictEqual(crossUser.body.runId, aliceRunId);
	});

	test('status returns the newest matching run per release', async () => {
		const response = await status(ALICE);
		assert.strictEqual(response.status, 200);
		assert.strictEqual(response.body.releases[0].run.runId, aliceRunId);
		assert.strictEqual(response.body.releases[0].run.login, 'alice');
		assert.strictEqual(response.body.releases[1].run, null);
		const otherProfile = await status(ALICE, { profileHash: 'f'.repeat(64) });
		assert.strictEqual(otherProfile.body.releases[0].run, null);
		const otherMajor = await status(ALICE, { runtimeMajor: '22' });
		assert.strictEqual(otherMajor.body.releases[0].run, null);
		const full = await status(ALICE, { mode: 'full' });
		assert.strictEqual(full.status, 200, JSON.stringify(full.body));
		assert.strictEqual(full.body.releases[0].run, null);
	});

	test('status queries on the runtime major and breaks submittedAt ties by id', async () => {
		const row = (id: string, runtimeVersion: string, submittedAt: number) => {
			const document = resultDocument();
			document.runtime.version = runtimeVersion;
			return runRecord(id, FRANK, 'frank', document, submittedAt);
		};
		const newerOnOtherMajor = Array.from({ length: MAX_STATUS_REQUEST_ROWS + 1 }, (_, i) =>
			row(hash(`frank-22-${i}`), '22.18.0', 2000 + i)
		);
		const tied = ['1'.repeat(64), 'f'.repeat(64), '8'.repeat(64)];
		await operation({
			operation: 'insert',
			database: 'data',
			table: 'Run',
			records: [...newerOnOtherMajor, ...tied.map((id) => row(id, '24.16.0', 1000))],
		});
		const response = await status(FRANK, { runtimeMajor: '24' });
		assert.strictEqual(response.status, 200, JSON.stringify(response.body));
		assert.strictEqual(response.body.releases[0].run.runId, 'f'.repeat(64));
	});

	test('only the submitter hides a run, and a hidden run leaves status', async () => {
		const byOther = await api('POST', hidePath(aliceRunId), {
			token: tokens.get(BOB),
			body: { hidden: true },
		});
		assert.strictEqual(byOther.status, 403, JSON.stringify(byOther.body));
		assert.strictEqual(byOther.body.code, 'not-owner');

		const hide = await api('POST', hidePath(aliceRunId), {
			token: tokens.get(ALICE),
			body: { hidden: true },
		});
		assert.deepStrictEqual(hide, { status: 200, body: { runId: aliceRunId, hidden: true } });
		assert.strictEqual((await status(ALICE)).body.releases[0].run, null);

		await api('POST', hidePath(aliceRunId), { token: tokens.get(ALICE), body: { hidden: false } });
		assert.strictEqual((await status(ALICE)).body.releases[0].run.runId, aliceRunId);
	});

	suite('dashboard', () => {
		let started: number;
		const ids = {
			slow: hash('dash-slow'),
			mid: hash('dash-mid'),
			fast: hash('dash-fast'),
			old: hash('dash-old'),
		};
		let profileHash: string;
		let admittedId: string | undefined;

		function dashboardRun(id: string, version: string, hz: number, offset: number) {
			const document = resultDocument();
			document.machine.cpuModel = 'Dashboard CPU';
			document.machine.profileHash = computeProfileHash(document.machine);
			document.rocksdbJs.version = version;
			for (const result of document.results) {
				if (result.status === 'ok') {
					result.throughput.mean = hz;
				}
			}
			profileHash = document.machine.profileHash;
			return runRecord(id, ALICE, 'alice', document, started + offset);
		}

		function series() {
			const query = new URLSearchParams({ profileHash, runtime: 'node', runtimeMajor: '24' });
			return api('GET', `${DASHBOARD_ROUTES.series}?${query}`);
		}

		async function points() {
			const response = await series();
			assert.strictEqual(response.status, 200, JSON.stringify(response.body));
			const benchmark = response.body.benchmarks.find((b: any) => b.id === 'get > one');
			return benchmark?.series[0].points ?? [];
		}

		async function dashboardProfile() {
			const response = await api('GET', DASHBOARD_ROUTES.profiles);
			assert.strictEqual(response.status, 200, JSON.stringify(response.body));
			return response.body.profiles.find((p: any) => p.profileHash === profileHash);
		}

		async function setHidden(id: string, hidden: boolean) {
			const response = await api('POST', hidePath(id), {
				token: tokens.get(ALICE),
				body: { hidden },
			});
			assert.strictEqual(response.status, 200, JSON.stringify(response.body));
		}

		before(async () => {
			started = Date.now();
			await operation({
				operation: 'insert',
				database: 'data',
				table: 'Run',
				records: [
					dashboardRun(ids.slow, '2.16.1', 100, 4),
					dashboardRun(ids.mid, '2.16.1', 200, 3),
					dashboardRun(ids.fast, '2.16.1', 600, 2),
					dashboardRun(ids.old, '2.15.0', 50, 1),
				],
			});
		});

		// Owned by Alice so her token can hide them; removed afterwards, since later tests count her runs.
		after(async () => {
			await operation({
				operation: 'delete',
				database: 'data',
				table: 'Run',
				hash_values: [...Object.values(ids), ...(admittedId ? [admittedId] : [])],
			});
		});

		test('a run admitted over HTTP reaches both reads with its statistics, and leaves on hide', async () => {
			const document = resultDocument();
			document.machine.cpuModel = 'Admitted CPU';
			document.machine.profileHash = computeProfileHash(document.machine);
			const response = await api('POST', ROUTES.runs, { token: tokens.get(ALICE), body: document });
			assert.strictEqual(response.status, 201, JSON.stringify(response.body));
			admittedId = response.body.runId;
			const listed = async () =>
				(await api('GET', DASHBOARD_ROUTES.profiles)).body.profiles.find(
					(p: any) => p.profileHash === document.machine.profileHash
				);
			assert.strictEqual((await listed())?.machine.cpuModel, 'Admitted CPU');
			const query = new URLSearchParams({
				profileHash: document.machine.profileHash,
				runtime: 'node',
				runtimeMajor: '24',
			});
			const body = (await api('GET', `${DASHBOARD_ROUTES.series}?${query}`)).body;
			const ok = document.results.find((result) => result.status === 'ok')!;
			const benchmark = body.benchmarks.find((b: any) => b.id === ok.id);
			assert.ok(ok.status === 'ok');
			assert.deepStrictEqual(benchmark.series[0].points, [
				{
					version: document.rocksdbJs.version,
					runs: 1,
					hz: { median: ok.throughput.mean, min: ok.throughput.mean, max: ok.throughput.mean },
					rme: ok.throughput.rme,
					p99: ok.latency.p99,
				},
			]);
			await setHidden(admittedId!, true);
			assert.strictEqual(await listed(), undefined);
			await setHidden(admittedId!, false);
			assert.strictEqual((await listed())?.runs, 1);
		});

		test('profiles lists each machine anonymously with exact fields', async () => {
			const response = await fetch(new URL(DASHBOARD_ROUTES.profiles, ctx.harper.httpURL));
			assert.strictEqual(response.headers.get('cache-control'), 'no-store');
			const body: any = await response.json();
			assert.deepStrictEqual(Object.keys(body).sort(), ['coveredFrom', 'profiles', 'truncated']);
			// The runtime-major status test stored more of Frank's runs than the window holds.
			assert.strictEqual(body.truncated, true);
			assert.ok(Date.parse(body.coveredFrom) < started);
			// Present only because the scan runs newest first: the window cannot reach older rows.
			assert.deepStrictEqual(
				body.profiles.find((p: any) => p.profileHash === profileHash),
				{
					profileHash,
					machine: {
						os: 'linux',
						arch: 'x64',
						libc: 'glibc',
						cpuModel: 'Dashboard CPU',
						cpuCores: 8,
						memoryBytes: 16 * 1024 ** 3,
						storage: { fsType: 'ext4', device: 'internal' },
					},
					runs: 4,
					lastSubmittedAt: new Date(started + 4).toISOString(),
					runtimes: [{ name: 'node', major: 24, runs: 4 }],
				}
			);
			assert.ok((await rateLimitKeys()).some((key) => /^read-address:[0-9a-f.:/]+:\d+$/.test(key)));
		});

		test('series aggregates each release from the stored statistics', async () => {
			assert.deepStrictEqual(await points(), [
				{ version: '2.15.0', runs: 1, hz: { median: 50, min: 50, max: 50 }, rme: 2, p99: 0.18 },
				{ version: '2.16.1', runs: 3, hz: { median: 200, min: 100, max: 600 }, rme: 2, p99: 0.18 },
			]);
		});

		test('a hide leaves the next read: medians move, a lone point and then the profile go', async () => {
			await setHidden(ids.fast, true);
			assert.deepStrictEqual((await points()).at(-1).hz, { median: 150, min: 100, max: 200 });
			await setHidden(ids.old, true);
			assert.deepStrictEqual(
				(await points()).map((p: any) => p.version),
				['2.16.1']
			);
			await setHidden(ids.slow, true);
			await setHidden(ids.mid, true);
			assert.strictEqual(await dashboardProfile(), undefined);
			assert.deepStrictEqual((await series()).body.benchmarks, []);
			for (const id of Object.values(ids)) {
				await setHidden(id, false);
			}
			assert.strictEqual((await dashboardProfile()).runs, 4);
			assert.strictEqual((await points()).at(-1).runs, 3);
		});

		test('status keeps its contract: no statistics or machine', async () => {
			const run = (await status(ALICE)).body.releases[0].run;
			assert.deepStrictEqual(Object.keys(run.results[0]).sort(), ['id', 'status', 'workloadHash']);
			assert.ok(!('machine' in run));
		});

		test('series refuses a bad query, and neither read answers a sub-path', async () => {
			const bad = await api(
				'GET',
				`${DASHBOARD_ROUTES.series}?profileHash=${profileHash}&runtime=node`
			);
			assert.strictEqual(bad.status, 400);
			assert.strictEqual(bad.body.code, 'invalid-request');
			for (const path of [`${DASHBOARD_ROUTES.series}/x`, `${DASHBOARD_ROUTES.profiles}/x`]) {
				const response = await api('GET', path);
				assert.strictEqual(response.status, 404, path);
			}
		});

		test('the page and its modules are served from web/, and nothing else is', async () => {
			const assets: Record<string, RegExp> = {
				'/': /^text\/html/,
				'/app.js': /javascript/,
				'/chart.js': /javascript/,
				'/model.js': /javascript/,
				'/trend-chart.js': /javascript/,
				'/style.css': /^text\/css/,
				'/favicon.svg': /^image\/svg\+xml/,
			};
			for (const [path, type] of Object.entries(assets)) {
				const response = await fetch(new URL(path, ctx.harper.httpURL));
				assert.strictEqual(response.status, 200, path);
				assert.match(response.headers.get('content-type') ?? '', type, path);
				await response.arrayBuffer();
			}
			const page = await (await fetch(new URL('/', ctx.harper.httpURL))).text();
			assert.match(page, /<title>rocksdb-js benchmarks<\/title>/);
			const raw = (path: string) =>
				new Promise<{ status: number; body: string }>((resolve, reject) => {
					const url = new URL(ctx.harper.httpURL);
					httpRequest({ host: url.hostname, port: url.port, path }, (response) => {
						let body = '';
						response.setEncoding('utf8');
						response.on('data', (chunk) => (body += chunk));
						response.on('end', () => resolve({ status: response.statusCode ?? 0, body }));
					})
						.on('error', reject)
						.end();
				});
			for (const path of [
				'/config.yaml',
				'/web/index.html',
				'/lib/dashboard.ts',
				'/%2e%2e/config.yaml',
				'/../config.yaml',
				'/api/v1/unknown',
			]) {
				const response = await raw(path);
				assert.notStrictEqual(response.status, 200, path);
				assert.ok(!response.body.includes('jsResource'), path);
				assert.ok(!response.body.includes('<title>'), path);
			}
		});
	});

	test('submissions that fail verification store nothing', async () => {
		const mutated = (mutate: (document: any) => void) => {
			const document = resultDocument();
			document.durationMs = 1;
			mutate(document);
			return document;
		};
		const cases: Array<[string, unknown, number, string]> = [
			[
				'root integrity',
				mutated((d) => (d.rocksdbJs.integrity = `sha512-${Buffer.from('x').toString('base64')}`)),
				422,
				'integrity-mismatch',
			],
			[
				'prebuild integrity',
				mutated(
					(d) => (d.rocksdbJs.prebuild.integrity = `sha512-${Buffer.from('x').toString('base64')}`)
				),
				422,
				'integrity-mismatch',
			],
			[
				'unknown suite version',
				mutated((d) => (d.suite.version = '0.9.0')),
				422,
				'suite-unpublished',
			],
			[
				'workload hash',
				mutated((d) => (d.results[0].workloadHash = 'b'.repeat(64))),
				422,
				'incomplete-run',
			],
			['truncated set', mutated((d) => d.results.pop()), 422, 'incomplete-run'],
			['profile hash', mutated((d) => (d.machine.cpuCores = 2)), 422, 'profile-hash-mismatch'],
			['features', mutated((d) => (d.rocksdbJs.features = [])), 422, 'features-mismatch'],
			[
				'blank skip reason',
				mutated((d) => {
					d.suite.mode = 'full';
					d.results.push({
						id: 'scan > all',
						workloadHash: hash('scan'),
						status: 'skipped',
						reason: ' ',
					});
				}),
				400,
				'invalid-document',
			],
		];
		for (const [name, body, statusCode, code] of cases) {
			const response = await api('POST', ROUTES.runs, { token: tokens.get(ALICE), body });
			assert.strictEqual(response.status, statusCode, `${name}: ${JSON.stringify(response.body)}`);
			assert.strictEqual(response.body.code, code, name);
		}
		const nonFinite = JSON.stringify(mutated(() => {})).replace('"mean":0.1', '"mean":1e999');
		const response = await api('POST', ROUTES.runs, { token: tokens.get(ALICE), raw: nonFinite });
		assert.strictEqual(response.status, 400, JSON.stringify(response.body));
		assert.strictEqual(response.body.code, 'invalid-document');
		assert.strictEqual((await storedRuns(ALICE)).length, 1);
	});

	test('the request body must be JSON and within the cluster body cap', async () => {
		const wrongType = await api('POST', ROUTES.runs, {
			token: tokens.get(ALICE),
			raw: JSON.stringify(resultDocument()),
			contentType: 'text/plain',
		});
		assert.strictEqual(wrongType.status, 415);
		const response = await fetch(new URL(ROUTES.runs, ctx.harper.httpURL), {
			method: 'POST',
			headers: { authorization: `Bearer ${tokens.get(ALICE)}`, 'content-type': 'application/json' },
			body: JSON.stringify({ padding: 'x'.repeat(MAX_BODY_BYTES) }),
		});
		assert.strictEqual(response.status, 413, await response.text());
	});

	test('a member who is not an owner cannot submit while submissions are owners-only', async () => {
		const token = await issue(CAROL);
		const response = await api('POST', ROUTES.runs, { token, body: resultDocument() });
		assert.strictEqual(response.status, 403);
		assert.strictEqual(response.body.code, 'submissions-closed');
	});

	test('a token outlives membership but is refused submissions', async () => {
		github.accounts.set(ALICE, { id: ALICE, login: 'alice', membership: 'none' });
		try {
			const document = resultDocument();
			document.durationMs = 2;
			const submit = await api('POST', ROUTES.runs, { token: tokens.get(ALICE), body: document });
			assert.strictEqual(submit.status, 403);
			assert.strictEqual(submit.body.code, 'not-a-member');
			const whoami = await api('GET', ROUTES.whoami, { token: tokens.get(ALICE) });
			assert.strictEqual(whoami.status, 200);
			assert.strictEqual(whoami.body.member, false);
		} finally {
			github.accounts.set(ALICE, { id: ALICE, login: 'alice', membership: 'active' });
		}
	});

	test('a GitHub outage fails closed', async () => {
		github.outage = true;
		try {
			const document = resultDocument();
			document.durationMs = 3;
			for (const response of [
				await api('GET', ROUTES.whoami, { token: tokens.get(ALICE) }),
				await api('POST', ROUTES.runs, { token: tokens.get(ALICE), body: document }),
				await exchange(ALICE),
			]) {
				assert.strictEqual(response.status, 502);
				assert.strictEqual(response.body.code, 'upstream-unavailable');
			}
		} finally {
			github.outage = false;
		}
		assert.strictEqual((await storedRuns(ALICE)).length, 1);
	});

	test('a revoked token is refused, even during an outage revocation needs no GitHub', async () => {
		const token = await issue(ALICE);
		github.outage = true;
		try {
			const revoke = await api('DELETE', ROUTES.currentToken, { token });
			assert.strictEqual(revoke.status, 204);
		} finally {
			github.outage = false;
		}
		assert.strictEqual((await api('GET', ROUTES.whoami, { token })).status, 401);
		assert.strictEqual((await api('GET', ROUTES.whoami, { token: tokens.get(ALICE) })).status, 200);
		await eventually(
			async () => typeof (await tokenRecord(tokens.get(ALICE)!)).lastUsedAt === 'number',
			'a used token records its last use'
		);
		assert.strictEqual((await tokenRecord(token)).lastUsedAt, null);
	});

	test('an expired token is refused', async () => {
		const token = `rjsb_${randomBytes(32).toString('base64url')}`;
		await operation({
			operation: 'insert',
			database: 'data',
			table: 'Token',
			records: [
				{
					id: hashToken(token),
					githubId: ALICE,
					name: 'old',
					createdAt: Date.now() - 2000,
					expiresAt: Date.now() - 1000,
					revokedAt: null,
					lastUsedAt: null,
				},
			],
		});
		assert.strictEqual((await api('GET', ROUTES.whoami, { token })).status, 401);
	});

	test('concurrent exchanges of one GitHub token issue one submit token', async () => {
		const githubToken = deviceFlowToken(CAROL);
		const responses = await Promise.all(
			Array.from({ length: 4 }, () => exchange(CAROL, githubToken))
		);
		const statuses = responses.map((response) => response.status).sort();
		assert.deepStrictEqual(statuses, [201, 409, 409, 409], JSON.stringify(responses));
	});

	test('concurrent identical submissions store one run', async () => {
		const document = resultDocument();
		document.durationMs = 5;
		// Every submission passes the unlocked duplicate check, then all reach the locked admission at once.
		npm.barrier = new Barrier(4);
		let responses: ApiResult[];
		try {
			responses = await Promise.all(
				Array.from({ length: 4 }, () =>
					api('POST', ROUTES.runs, { token: tokens.get(BOB), body: document })
				)
			);
		} finally {
			npm.barrier = undefined;
		}
		const statuses = responses.map((response) => response.status).sort();
		assert.deepStrictEqual(statuses, [200, 200, 200, 201], JSON.stringify(responses));
		assert.strictEqual(new Set(responses.map((response) => response.body.runId)).size, 1);
		assert.strictEqual((await storedRuns(BOB)).length, 2);
	});

	test('concurrent exchanges never exceed the active token cap', async () => {
		// Every exchange passes the unlocked pre-check, then all reach the locked create at once.
		github.revocationBarrier = new Barrier(12);
		let responses: ApiResult[];
		try {
			responses = await Promise.all(Array.from({ length: 12 }, () => exchange(ERIN)));
		} finally {
			github.revocationBarrier = undefined;
		}
		const statuses = responses.map((response) => response.status).sort();
		assert.deepStrictEqual(statuses, [...Array(10).fill(201), 409, 409], JSON.stringify(responses));
		assert.ok(
			responses.every(
				(response) => response.status === 201 || response.body.code === TOKEN_LIMIT_CODE
			)
		);
		erinTokens = responses
			.filter((response) => response.status === 201)
			.map((response) => response.body.token);
	});

	test('an account at the cap recovers by revoking every token in the exchange', async () => {
		assert.strictEqual(erinTokens.length, 10);
		const refused = await exchange(ERIN);
		assert.strictEqual(refused.status, 409);
		assert.strictEqual(refused.body.code, TOKEN_LIMIT_CODE);
		assert.match(refused.body.error, /setup --revoke-all/);

		const response = await exchange(ERIN, undefined, true);
		assert.strictEqual(response.status, 201, JSON.stringify(response.body));
		for (const token of erinTokens) {
			assert.strictEqual((await api('GET', ROUTES.whoami, { token })).status, 401);
		}
		assert.strictEqual(
			(await api('GET', ROUTES.whoami, { token: response.body.token })).status,
			200
		);
		assert.strictEqual((await api('GET', ROUTES.whoami, { token: tokens.get(ALICE) })).status, 200);
	});

	test('submit tokens are refused while bench_submitter holds another role', async () => {
		const users = await operation({ operation: 'list_users' });
		const adminRole = users.find((user: any) => user.username === ctx.harper.admin.username).role
			.role;
		await operation({ operation: 'alter_user', username: 'bench_submitter', role: adminRole });
		try {
			await restartSite(ctx, options);
			const deadline = Date.now() + 3000;
			while (Date.now() < deadline) {
				const response = await api('GET', ROUTES.whoami, { token: tokens.get(ALICE) });
				assert.strictEqual(response.status, 401, JSON.stringify(response.body));
				assert.strictEqual(response.body.error, SUBMIT_TOKENS_DISABLED);
				await sleep(200);
			}
		} finally {
			await operation({
				operation: 'alter_user',
				username: 'bench_submitter',
				role: 'bench_submitter',
			});
			await restartSite(ctx, options);
		}
		await eventually(
			async () => (await api('GET', ROUTES.whoami, { token: tokens.get(ALICE) })).status === 200,
			'submit tokens work again'
		);
	});

	test('closing submissions refuses owners; status still answers', async () => {
		await restartSite(ctx, { ...options, submissions: 'off' });
		const document = resultDocument();
		document.durationMs = 4;
		const response = await api('POST', ROUTES.runs, { token: tokens.get(BOB), body: document });
		assert.strictEqual(response.status, 403);
		assert.strictEqual(response.body.code, 'submissions-closed');
		assert.strictEqual((await status(ALICE)).body.releases[0].run.runId, aliceRunId);
	});
});
