import { ApiError } from '../../lib/errors.ts';
import { type RunRecord, runRecord } from '../../lib/runs.ts';
import {
	MAX_STATUS_REQUEST_ROWS,
	MAX_STATUS_SCAN_ROWS,
	parseStatusQuery,
	readStatus,
} from '../../lib/status.ts';
import { MAX_STATUS_VERSIONS, type StatusQuery } from '../../shared/contract.ts';
import { resultDocument } from '../fixtures.ts';
import assert from 'node:assert';
import { describe, test } from 'node:test';

const query = (values: Record<string, string>) => parseStatusQuery(new URLSearchParams(values));
const base = { githubId: '7', versions: '2.16.1,2.15.0', runtime: 'node', mode: 'essential' };

describe('parseStatusQuery', () => {
	test('reads every parameter by name', () => {
		const profileHash = 'a'.repeat(64);
		assert.deepStrictEqual(query({ ...base, runtimeMajor: '24', profileHash }), {
			githubId: 7,
			versions: ['2.16.1', '2.15.0'],
			runtime: 'node',
			mode: 'essential',
			runtimeMajor: 24,
			profileHash,
		});
		assert.deepStrictEqual(query(base), {
			githubId: 7,
			versions: ['2.16.1', '2.15.0'],
			runtime: 'node',
			mode: 'essential',
		});
	});

	test('refuses malformed or oversized queries', () => {
		const versions = (count: number) =>
			Array.from({ length: count }, (_, i) => `1.0.${i}`).join(',');
		assert.doesNotThrow(() => query({ ...base, versions: versions(MAX_STATUS_VERSIONS) }));
		for (const values of [
			{ ...base, githubId: '0' },
			{ ...base, githubId: 'alice' },
			{ ...base, versions: '' },
			{ ...base, versions: '2.16.1,,2.15.0' },
			{ ...base, versions: '2.16.1,' },
			{ ...base, versions: '2.16.1,2.15.0,2.16.1' },
			{ ...base, versions: '2.16.1,latest' },
			{ ...base, versions: versions(MAX_STATUS_VERSIONS + 1) },
			{ ...base, runtime: 'deno' },
			{ ...base, mode: 'quick' },
			{ ...base, runtimeMajor: '-1' },
			{ ...base, profileHash: 'A'.repeat(64) },
		]) {
			assert.throws(
				() => query(values),
				(error) => error instanceof ApiError && error.statusCode === 400,
				JSON.stringify(values)
			);
		}
	});
});

function run(id: string, overrides: Partial<RunRecord>): RunRecord {
	return { ...runRecord(id, 7, 'alice', resultDocument(), 1000), ...overrides };
}

describe('readStatus', () => {
	const statusQuery: StatusQuery = {
		githubId: 7,
		versions: ['2.16.1', '2.15.0'],
		runtime: 'node',
		mode: 'essential',
	};

	async function status(records: RunRecord[], overrides: Partial<StatusQuery> = {}) {
		const asked: string[] = [];
		const response = await readStatus(
			{ ...statusQuery, ...overrides },
			async function* (_query, version) {
				asked.push(version);
				yield* records
					.filter((record) => record.rocksdbJsVersion === version)
					.sort((left, right) => right.submittedAt - left.submittedAt);
			}
		);
		return { response, asked };
	}

	test('answers every requested version in order, querying each release once', async () => {
		const { response, asked } = await status([
			run('a', { submittedAt: 1 }),
			run('b', { submittedAt: 2 }),
		]);
		assert.deepStrictEqual(asked, ['2.16.1', '2.15.0']);
		assert.deepStrictEqual(
			response.releases.map((release) => [release.version, release.run?.runId ?? null]),
			[
				['2.16.1', 'b'],
				['2.15.0', null],
			]
		);
		assert.strictEqual(response.releases[0].run?.submittedAt, new Date(2).toISOString());
	});

	test('skips hidden runs and runs that do not match', async () => {
		const records = [
			run('hidden', { submittedAt: 5, hidden: true }),
			run('node22', { submittedAt: 4, runtimeVersion: '22.18.0' }),
			run('essential', { submittedAt: 3 }),
			run('full', { submittedAt: 2, suiteMode: 'full' }),
		];
		assert.strictEqual((await status(records)).response.releases[0].run?.runId, 'node22');
		assert.strictEqual(
			(await status(records, { runtimeMajor: 24 })).response.releases[0].run?.runId,
			'essential'
		);
		assert.strictEqual(
			(await status(records, { mode: 'full' })).response.releases[0].run?.runId,
			'full'
		);
		assert.strictEqual(
			(await status(records, { profileHash: 'f'.repeat(64) })).response.releases[0].run,
			null
		);
	});

	test('skips the runs a store should leave out, counting only other major versions per release', async () => {
		const many = (count: number, overrides: Partial<RunRecord>) =>
			Array.from({ length: count }, (_, i) => run(`r${i}`, { submittedAt: 10 + i, ...overrides }));
		const older = run('older', { submittedAt: 1 });
		const skipped = [
			...many(MAX_STATUS_SCAN_ROWS * 2, { hidden: true }),
			...many(MAX_STATUS_SCAN_ROWS * 2, { profileHash: 'f'.repeat(64) }),
			older,
		];
		assert.strictEqual(
			(await status(skipped, { profileHash: older.profileHash })).response.releases[0].run?.runId,
			'older'
		);
		const essential = [...many(MAX_STATUS_SCAN_ROWS * 2, {}), run('full', { suiteMode: 'full' })];
		assert.strictEqual(
			(await status(essential, { mode: 'full' })).response.releases[0].run?.runId,
			'full'
		);
	});

	const otherMajor = (count: number, version = '2.16.1') =>
		Array.from({ length: count }, (_, i) =>
			run(`${version}-m${i}`, {
				submittedAt: 10 + i,
				runtimeVersion: '22.18.0',
				rocksdbJsVersion: version,
			})
		);

	function readInOrder(records: RunRecord[], overrides: Partial<StatusQuery>) {
		let yielded = 0;
		const response = readStatus(
			{ ...statusQuery, runtimeMajor: 24, ...overrides },
			async function* (_query, version) {
				for (const record of records) {
					if (record.rocksdbJsVersion === version) {
						yielded++;
						yield record;
					}
				}
			}
		);
		return { response, yielded: () => yielded };
	}

	const tooMany = (pattern: RegExp) => (error: unknown) =>
		error instanceof ApiError &&
		error.statusCode === 422 &&
		error.code === 'too-many-runs' &&
		pattern.test(error.message);

	test('without profileHash, refuses past the per-release bound on other major versions', async () => {
		const records = [...otherMajor(MAX_STATUS_SCAN_ROWS * 10), run('older', { submittedAt: 1 })];
		const { response, yielded } = readInOrder(records, {});
		await assert.rejects(response, tooMany(/narrow the query with profileHash/));
		assert.strictEqual(yielded(), MAX_STATUS_SCAN_ROWS + 1);
	});

	test('with profileHash, searches past other major versions up to the request budget', async () => {
		const older = run('older', { submittedAt: 1 });
		const found = readInOrder([...otherMajor(MAX_STATUS_SCAN_ROWS * 5), older], {
			profileHash: older.profileHash,
		});
		assert.strictEqual((await found.response).releases[0].run?.runId, 'older');

		const refused = readInOrder([...otherMajor(MAX_STATUS_REQUEST_ROWS), older], {
			profileHash: older.profileHash,
		});
		await assert.rejects(refused.response, tooMany(/hide runs on other major versions/));
		assert.strictEqual(refused.yielded(), MAX_STATUS_REQUEST_ROWS + 1);
	});

	test('the row budget spans every version of a request', async () => {
		const half = MAX_STATUS_REQUEST_ROWS / 2;
		const records = ['2.16.1', '2.15.0'].flatMap((version) => [
			...otherMajor(half, version),
			run(`${version}-older`, { submittedAt: 1, rocksdbJsVersion: version }),
		]);
		const profileHash = records[0].profileHash;
		const one = readInOrder(records, { profileHash, versions: ['2.15.0'] });
		assert.strictEqual((await one.response).releases[0].run?.runId, '2.15.0-older');
		const both = readInOrder(records, { profileHash });
		await assert.rejects(both.response, tooMany(/fewer versions/));
		assert.strictEqual(both.yielded(), MAX_STATUS_REQUEST_ROWS + 1);
	});

	test('summarizes only runs on the requested major version', async () => {
		let summarized = 0;
		const counted = (record: RunRecord): RunRecord => {
			const login = record.login;
			return Object.defineProperty({ ...record }, 'login', {
				enumerable: true,
				get: () => {
					summarized++;
					return login;
				},
			});
		};
		const records = [...otherMajor(10), run('match', { submittedAt: 1 })].map(counted);
		const { response } = readInOrder(records, { profileHash: records[0].profileHash });
		assert.strictEqual((await response).releases[0].run?.runId, 'match');
		assert.strictEqual(summarized, 1);
	});

	test('summarizes a run as the contract describes', async () => {
		const { response } = await status([run('a', {})]);
		assert.deepStrictEqual(response.releases[0].run, {
			runId: 'a',
			login: 'alice',
			profileHash: resultDocument().machine.profileHash,
			rocksdbJsVersion: '2.16.1',
			runtime: { name: 'node', version: '24.16.0' },
			suite: { version: '0.1.0', mode: 'essential' },
			results: [
				{ id: 'get > one', workloadHash: resultDocument().results[0].workloadHash, status: 'ok' },
				{ id: 'get > many', workloadHash: resultDocument().results[1].workloadHash, status: 'ok' },
				{
					id: 'get > future',
					workloadHash: resultDocument().results[2].workloadHash,
					status: 'skipped',
					reason: 'feature-missing:futureFeature',
				},
			],
			submittedAt: new Date(1000).toISOString(),
		});
	});
});
