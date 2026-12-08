import { computeStatus } from '../src/commands/status.ts';
import type { RunSummary } from '../src/contract.ts';
import type { Packument } from '../src/install.ts';
import type { Manifest } from '../src/manifest.ts';
import { describe, expect, it } from 'vitest';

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

describe('computeStatus', () => {
	it('classifies every stable release, newest first', () => {
		const runs = [
			run('2.1.0'),
			run('2.2.0', { results: [{ id: 'get', workloadHash: 'old', status: 'ok' }] }),
		];
		expect(
			computeStatus(manifest, packument, machine, runs, 'full', { name: 'node', major: 24 })
		).toEqual([
			{ version: '2.3.0', state: 'missing' },
			{ version: '2.2.0', state: 'stale', changed: 2 },
			{ version: '2.1.0', state: 'ok' },
			{ version: '2.0.0', state: 'no-prebuild' },
			{ version: '1.5.0', state: 'below-minimum' },
		]);
	});

	it('counts a release without a local prebuild across all profiles', () => {
		const runs = [run('2.0.0')];
		expect(
			computeStatus(manifest, packument, undefined, runs, 'full', { name: 'node' }).find(
				(status) => status.version === '2.0.0'
			)
		).toEqual({ version: '2.0.0', state: 'ok' });
	});

	it('uses the newest matching run', () => {
		const runs = [
			run('2.3.0', { results: [], submittedAt: '2026-11-01T00:00:00Z' }),
			run('2.3.0', { submittedAt: '2026-12-02T00:00:00Z' }),
		];
		const status = computeStatus(manifest, packument, machine, runs, 'full', { name: 'node' });
		expect(status[0]).toEqual({ version: '2.3.0', state: 'ok' });
	});

	it('matches the runtime and its major version', () => {
		const runs = [run('2.3.0', { runtime: { name: 'node', version: '22.18.0' } })];
		expect(
			computeStatus(manifest, packument, machine, runs, 'full', { name: 'node', major: 24 })[0]
				.state
		).toBe('missing');
		expect(
			computeStatus(manifest, packument, machine, runs, 'full', { name: 'node' })[0].state
		).toBe('ok');
		expect(
			computeStatus(manifest, packument, machine, runs, 'full', { name: 'bun' })[0].state
		).toBe('missing');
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
				[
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
					}),
				],
				'essential',
				{ name: 'node' }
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

	it('counts a full run for essential but not an essential run for full', () => {
		const runs = [run('2.3.0', { suite: { version: '0.1.0', mode: 'essential' } })];
		expect(
			computeStatus(manifest, packument, machine, runs, 'essential', { name: 'node' })[0].state
		).toBe('ok');
		expect(
			computeStatus(manifest, packument, machine, runs, 'full', { name: 'node' })[0].state
		).toBe('missing');
	});
});
