import {
	candidateVersions,
	computeStatus,
	pendingVersions,
	statusCommand,
} from '../src/commands/status.ts';
import { type Credentials, resolvePaths, TOKEN_KEY, URL_KEY } from '../src/config.ts';
import type { RunSummary } from '../src/contract.ts';
import type { Packument } from '../src/install.ts';
import type { Machine } from '../src/machine.ts';
import type { Manifest } from '../src/manifest.ts';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';

const machine = { os: 'darwin', arch: 'arm64', libc: null } as const;
const prebuild = '@harperfast/rocksdb-js-darwin-arm64';

function release(version: string, withPrebuild: boolean = true): Packument['versions'][string] {
	return {
		version,
		dist: { integrity: `sha512-${version}`, tarball: '' },
		optionalDependencies: withPrebuild ? { [prebuild]: version } : undefined,
	};
}

const packument: Packument = {
	name: '@harperfast/rocksdb-js',
	versions: {
		'1.5.0': release('1.5.0'),
		'2.0.0': release('2.0.0', false),
		'2.1.0': release('2.1.0'),
		'2.2.0': release('2.2.0'),
		'2.3.0': release('2.3.0'),
		'2.4.0-beta.1': release('2.4.0-beta.1'),
	},
};

const manifest: Manifest = {
	schemaVersion: 1,
	package: '@harperfast/rocksdb-js-bench',
	version: '0.1.0',
	minimumVersion: '2.0.0',
	features: {},
	vitest: '5.1.1',
	tinybench: '6.2.5',
	benchmarks: [
		{
			id: 'get',
			file: 'a.bench.mjs',
			mode: 'essential',
			kind: 'single',
			requires: [],
			skippable: false,
			workloadHash: 'h-get',
		},
		{
			id: 'put',
			file: 'a.bench.mjs',
			mode: 'full',
			kind: 'single',
			requires: [],
			skippable: false,
			workloadHash: 'h-put',
		},
	],
};

function run(version: string, overrides: Partial<RunSummary> = {}): RunSummary {
	return {
		runId: `r-${version}`,
		login: 'octo',
		profileHash: 'p',
		rocksdbJsVersion: version,
		runtime: { name: 'node', version: '24.1.0' },
		suite: { version: '0.1.0', mode: 'full' },
		results: [
			{ id: 'get', workloadHash: 'h-get', status: 'ok' },
			{ id: 'put', workloadHash: 'h-put', status: 'ok' },
		],
		submittedAt: '2026-12-01T00:00:00Z',
		...overrides,
	};
}

const latest = (...runs: RunSummary[]) =>
	new Map(runs.map((entry) => [entry.rocksdbJsVersion, entry]));

describe('candidateVersions', () => {
	it('asks only about releases this machine could measure', () => {
		expect(candidateVersions(manifest, packument, machine)).toEqual(['2.1.0', '2.2.0', '2.3.0']);
	});

	it('keeps releases without a local prebuild across all profiles', () => {
		expect(candidateVersions(manifest, packument, undefined)).toEqual([
			'2.0.0',
			'2.1.0',
			'2.2.0',
			'2.3.0',
		]);
	});
});

describe('computeStatus', () => {
	it('classifies every stable release, newest first', () => {
		const runs = latest(
			run('2.1.0'),
			run('2.2.0', { results: [{ id: 'get', workloadHash: 'old', status: 'ok' }] })
		);
		expect(computeStatus(manifest, packument, machine, runs, 'full')).toEqual([
			{ version: '2.3.0', state: 'missing' },
			{ version: '2.2.0', state: 'stale', changed: 2 },
			{ version: '2.1.0', state: 'ok' },
			{ version: '2.0.0', state: 'no-prebuild' },
			{ version: '1.5.0', state: 'below-minimum' },
		]);
	});

	it('counts a release without a local prebuild across all profiles', () => {
		expect(
			computeStatus(manifest, packument, undefined, latest(run('2.0.0')), 'full').find(
				(status) => status.version === '2.0.0'
			)
		).toEqual({ version: '2.0.0', state: 'ok' });
	});

	it('marks a release stale when a corrected feature range changes what it measures', () => {
		const featured: Manifest = {
			...manifest,
			features: { getMany: '>=2.2.0' },
			benchmarks: [{ ...manifest.benchmarks[0], requires: ['getMany'] }],
		};
		const statusOf = (version: string, outcome: 'ok' | 'feature' | 'skipIf', skippable = false) =>
			computeStatus(
				{ ...featured, benchmarks: [{ ...featured.benchmarks[0], skippable }] },
				packument,
				machine,
				latest(
					run(version, {
						results: [
							outcome === 'ok'
								? { id: 'get', workloadHash: 'h-get', status: 'ok' }
								: {
										id: 'get',
										workloadHash: 'h-get',
										status: 'skipped',
										reason: outcome === 'feature' ? 'feature-missing:getMany' : 'no zstd',
									},
						],
					})
				),
				'essential'
			).find((entry) => entry.version === version)?.state;
		// Widened: a release once skipped for the feature now provides it.
		expect(statusOf('2.2.0', 'feature')).toBe('stale');
		expect(statusOf('2.2.0', 'ok')).toBe('ok');
		// A skipIf benchmark may still skip on a release that provides the feature, but not for it.
		expect(statusOf('2.2.0', 'skipIf', true)).toBe('ok');
		expect(statusOf('2.2.0', 'feature', true)).toBe('stale');
		// Narrowed: a release once measured now lacks the feature.
		expect(statusOf('2.1.0', 'ok')).toBe('stale');
		expect(statusOf('2.1.0', 'feature')).toBe('ok');
		expect(statusOf('2.1.0', 'feature', true)).toBe('ok');
	});

	it('ignores results a full run reports beyond an essential suite', () => {
		expect(
			computeStatus(manifest, packument, machine, latest(run('2.3.0')), 'essential')[0].state
		).toBe('ok');
	});
});

describe('status queries', () => {
	const nodeMajor = Number(process.versions.node.split('.')[0]);
	let dir: string | undefined;

	afterEach(() => {
		vi.unstubAllGlobals();
		vi.unstubAllEnvs();
		vi.restoreAllMocks();
		if (dir) {
			rmSync(dir, { recursive: true, force: true });
			dir = undefined;
		}
	});

	/** Stubs `fetch`, answering each URL (without its query) from `routes`. */
	function stubFetch(routes: Record<string, (url: URL) => unknown>): URL[] {
		const urls: URL[] = [];
		vi.stubGlobal('fetch', async (input: string | URL) => {
			const url = new URL(String(input));
			urls.push(url);
			const route = routes[`${url.origin}${url.pathname}`];
			if (!route) {
				throw new Error(`unexpected request ${url}`);
			}
			return new Response(JSON.stringify(route(url)), { status: 200 });
		});
		return urls;
	}

	const statusAnswer = (url: URL) => ({
		releases: url.searchParams
			.get('versions')!
			.split(',')
			.map((version) => ({
				version,
				run:
					version === '2.1.0'
						? run(version, { runtime: { name: 'node', version: process.versions.node } })
						: null,
			})),
	});

	it.skipIf(process.versions.bun)(
		'asks about the releases this machine can run, by GitHub id and profile',
		async () => {
			const urls = stubFetch({
				'https://bench.example/api/v1/whoami': () => ({
					login: 'octo',
					githubId: 7,
					member: true,
					tokenExpiresAt: null,
				}),
				'https://bench.example/api/v1/status': statusAnswer,
			});
			const credentials: Credentials = {
				serverUrl: new URL('https://bench.example'),
				token: 'rjsb_x',
				tokenWithheld: false,
				tokenFromEnv: false,
			};
			const local = { ...machine, profileHash: 'p' } as Machine;
			await expect(
				pendingVersions(credentials, manifest, packument, local, { mode: 'full', runtime: 'node' })
			).resolves.toEqual(['2.2.0', '2.3.0']);
			const query = Object.fromEntries(urls[1].searchParams);
			expect(query).toEqual({
				githubId: '7',
				versions: '2.1.0,2.2.0,2.3.0',
				runtime: 'node',
				runtimeMajor: String(nodeMajor),
				mode: 'full',
				profileHash: 'p',
			});
		}
	);

	it.skipIf(process.versions.bun)(
		"shows another user's runs across profiles without a token",
		async () => {
			dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-status-'));
			vi.stubEnv(URL_KEY, 'https://bench.example');
			vi.stubEnv(TOKEN_KEY, '');
			const output: string[] = [];
			vi.spyOn(console, 'log').mockImplementation((line) => output.push(String(line)));
			const urls = stubFetch({
				'https://registry.npmjs.org/@harperfast%2frocksdb-js': () => packument,
				'https://api.github.com/users/someone': () => ({ login: 'Someone', id: 99 }),
				'https://bench.example/api/v1/status': statusAnswer,
			});
			const paths = resolvePaths({ XDG_CONFIG_HOME: dir, XDG_CACHE_HOME: dir }, 'linux', dir);
			await expect(
				statusCommand(
					{ user: 'someone', allProfiles: true, runtime: 'node', mode: 'full' },
					manifest,
					paths
				)
			).resolves.toBe(0);
			const status = urls.find((url) => url.pathname === '/api/v1/status')!;
			expect(status.searchParams.get('githubId')).toBe('99');
			expect(status.searchParams.get('versions')).toBe('2.0.0,2.1.0,2.2.0,2.3.0');
			expect(status.searchParams.has('profileHash')).toBe(false);
			expect(output[0]).toMatch(/^Someone · all profiles/);
			expect(output.join('\n')).toMatch(/2\.1\.0\s+ok/);
		}
	);
});
