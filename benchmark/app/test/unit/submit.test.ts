import { runKey } from '../../lib/canonical-json.ts';
import { ApiError, UpstreamError } from '../../lib/errors.ts';
import type { Membership } from '../../lib/github.ts';
import { createNpmClient } from '../../lib/npm.ts';
import { RATE_RULES } from '../../lib/rate-limit.ts';
import { readSettings } from '../../lib/settings.ts';
import { loadManifest, submitRun, type SubmitDeps } from '../../lib/submit.ts';
import { memoryCounters, memoryManifests, memoryRuns } from '../fakes.ts';
import { resultDocument, SUITE_VERSION, suiteManifest } from '../fixtures.ts';
import { type NpmMock, startNpmMock } from '../mocks.ts';
import assert from 'node:assert';
import { after, before, beforeEach, describe, test } from 'node:test';

function refusedWith(status: number, code: string) {
	return (error: unknown) =>
		error instanceof ApiError && error.statusCode === status && error.code === code;
}

describe('submitRun', () => {
	let npm: NpmMock;
	let deps: SubmitDeps & {
		quota: ReturnType<typeof memoryCounters>;
		runs: ReturnType<typeof memoryRuns>;
		manifests: ReturnType<typeof memoryManifests>;
	};
	let membership: Membership | Error;
	const memberships: number[] = [];

	before(async () => {
		npm = await startNpmMock();
	});

	after(() => npm.close());

	const slots = (rule: { scope: string }) =>
		[...deps.quota.counts]
			.filter(([key]) => key.startsWith(`${rule.scope}:`))
			.reduce((total, [, count]) => total + count, 0);

	beforeEach(() => {
		npm.calls.length = 0;
		memberships.length = 0;
		membership = { login: 'alice', member: true };
		deps = {
			settings: readSettings(
				(name) => ({ BENCH_SUBMISSIONS: 'owners', BENCH_OWNERS: '7' })[name as string]
			),
			now: () => 1_000_000,
			quota: memoryCounters(),
			github: {
				async membership(githubId) {
					memberships.push(githubId);
					if (membership instanceof Error) {
						throw membership;
					}
					return membership;
				},
			},
			npm: createNpmClient(new URL(npm.url)),
			manifests: memoryManifests(),
			runs: memoryRuns(),
		};
	});

	test('stores a verified run with its document', async () => {
		const result = await submitRun(deps, 7, resultDocument());
		assert.deepStrictEqual(result, {
			created: true,
			response: { runId: runKey(7, resultDocument()), duplicate: false },
		});
		const record = deps.runs.records.get(result.response.runId)!;
		assert.strictEqual(record.login, 'alice');
		assert.strictEqual(record.hidden, false);
		assert.strictEqual(record.submittedAt, 1_000_000);
		assert.deepStrictEqual(deps.runs.documents.get(result.response.runId), resultDocument());
		assert.ok(deps.manifests.entries.has(SUITE_VERSION));
	});

	test('reports a resubmission as a duplicate without verifying it again', async () => {
		await submitRun(deps, 7, resultDocument());
		npm.calls.length = 0;
		memberships.length = 0;
		const again = await submitRun(deps, 7, resultDocument());
		assert.strictEqual(again.created, false);
		assert.strictEqual(again.response.duplicate, true);
		assert.deepStrictEqual(npm.calls, []);
		assert.deepStrictEqual(memberships, []);
		assert.strictEqual(slots(RATE_RULES.submit), 1);
		assert.strictEqual(slots(RATE_RULES.submitRequest), 2);
	});

	test('the request quota refuses a replay before the document is read', async () => {
		await submitRun(deps, 7, resultDocument());
		for (let i = 1; i < RATE_RULES.submitRequest.limit; i++) {
			await submitRun(deps, 7, resultDocument());
		}
		let lookups = 0;
		const exists = deps.runs.exists;
		deps.runs.exists = (id) => {
			lookups++;
			return exists(id);
		};
		await assert.rejects(submitRun(deps, 7, {}), refusedWith(429, 'rate-limited'));
		await assert.rejects(submitRun(deps, 7, resultDocument()), refusedWith(429, 'rate-limited'));
		assert.strictEqual(lookups, 0);
		assert.strictEqual(slots(RATE_RULES.submit), 1);
	});

	test('the submissions switch refuses before any other work', async () => {
		await assert.rejects(
			submitRun(deps, 8, { not: 'a document' }),
			refusedWith(403, 'submissions-closed')
		);
		assert.strictEqual(deps.quota.counts.size, 0);
		assert.deepStrictEqual(memberships, []);
	});

	test('an invalid document costs no submit quota and reaches neither GitHub nor npm', async () => {
		const document = resultDocument();
		document.machine.cpuCores = 64;
		await assert.rejects(submitRun(deps, 7, document), refusedWith(422, 'profile-hash-mismatch'));
		await assert.rejects(submitRun(deps, 7, {}), refusedWith(400, 'invalid-document'));
		assert.strictEqual(slots(RATE_RULES.submit), 0);
		assert.strictEqual(slots(RATE_RULES.submitRequest), 2);
		assert.deepStrictEqual(memberships, []);
		assert.deepStrictEqual(npm.calls, []);
	});

	test('the quota is reserved before GitHub and npm, and refuses once spent', async () => {
		membership = { login: 'alice', member: false };
		for (let i = 0; i < RATE_RULES.submit.limit; i++) {
			await assert.rejects(submitRun(deps, 7, resultDocument()), refusedWith(403, 'not-a-member'));
		}
		const calls = memberships.length;
		await assert.rejects(submitRun(deps, 7, resultDocument()), refusedWith(429, 'rate-limited'));
		assert.strictEqual(memberships.length, calls);
	});

	test('a non-member stores nothing and reaches no registry', async () => {
		membership = { login: 'alice', member: false };
		await assert.rejects(submitRun(deps, 7, resultDocument()), refusedWith(403, 'not-a-member'));
		assert.strictEqual(deps.runs.records.size, 0);
		assert.deepStrictEqual(npm.calls, []);
	});

	test('a GitHub outage fails closed', async () => {
		membership = new UpstreamError('down');
		await assert.rejects(submitRun(deps, 7, resultDocument()), UpstreamError);
		assert.strictEqual(deps.runs.records.size, 0);
	});

	test('refuses runs that fail the release or manifest checks, storing nothing', async () => {
		const unpublished = resultDocument();
		unpublished.suite.version = '0.9.0';
		await assert.rejects(submitRun(deps, 7, unpublished), refusedWith(422, 'suite-unpublished'));
		const truncated = resultDocument();
		truncated.results.pop();
		await assert.rejects(submitRun(deps, 7, truncated), refusedWith(422, 'incomplete-run'));
		const features = resultDocument();
		features.rocksdbJs.features = [];
		await assert.rejects(submitRun(deps, 7, features), refusedWith(422, 'features-mismatch'));
		assert.strictEqual(deps.runs.records.size, 0);
	});

	test('another submitter of the same document gets a new run', async () => {
		deps.settings = readSettings((name) => (name === 'BENCH_SUBMISSIONS' ? 'on' : undefined));
		const first = await submitRun(deps, 7, resultDocument());
		const second = await submitRun(deps, 8, resultDocument());
		assert.notStrictEqual(first.response.runId, second.response.runId);
		assert.strictEqual(second.created, true);
	});
});

describe('loadManifest', () => {
	test('concurrent loads of one suite fetch it once', async () => {
		const npm = await startNpmMock();
		try {
			const manifests = memoryManifests();
			const client = createNpmClient(new URL(npm.url));
			const loaded = await Promise.all(
				Array.from({ length: 4 }, () =>
					loadManifest({ npm: client, manifests, now: () => 1 }, SUITE_VERSION)
				)
			);
			assert.ok(
				loaded.every((manifest) => JSON.stringify(manifest) === JSON.stringify(suiteManifest()))
			);
			assert.strictEqual(npm.calls.filter((call) => call.endsWith('.tgz')).length, 1);
		} finally {
			await npm.close();
		}
	});

	test('serves a cached manifest without the registry', async () => {
		const manifests = memoryManifests();
		await manifests.put(SUITE_VERSION, suiteManifest(), 'sha512-x', 1);
		const npm = createNpmClient(new URL('http://127.0.0.1:1/'), async () => {
			throw new Error('unexpected fetch');
		});
		assert.deepStrictEqual(
			await loadManifest({ npm, manifests, now: () => 1 }, SUITE_VERSION),
			suiteManifest()
		);
	});

	test('replaces a cached manifest an older validator admitted from the registry', async () => {
		const npm = await startNpmMock();
		try {
			const manifests = memoryManifests();
			await manifests.put(
				SUITE_VERSION,
				{ ...suiteManifest(), minimumVersion: '02.0.0' },
				'sha512-x',
				1
			);
			const client = createNpmClient(new URL(npm.url));
			assert.deepStrictEqual(
				await loadManifest({ npm: client, manifests, now: () => 2 }, SUITE_VERSION),
				suiteManifest()
			);
			assert.deepStrictEqual(await manifests.get(SUITE_VERSION), suiteManifest());
			assert.strictEqual(npm.calls.filter((call) => call.endsWith('.tgz')).length, 1);
		} finally {
			await npm.close();
		}
	});

	test('refuses when the registry cannot replace an invalid cached manifest', async () => {
		const manifests = memoryManifests();
		await manifests.put(
			SUITE_VERSION,
			{ ...suiteManifest(), minimumVersion: '02.0.0' },
			'sha512-x',
			1
		);
		const npm = createNpmClient(new URL('http://127.0.0.1:1/'), async () => {
			throw new Error('registry unreachable');
		});
		await assert.rejects(loadManifest({ npm, manifests, now: () => 1 }, SUITE_VERSION));
	});
});
