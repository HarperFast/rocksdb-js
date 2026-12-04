import { resolvePaths } from '../src/config.ts';
import { featuresFor } from '../src/features.ts';
import {
	assertStableVersion,
	hasPrebuild,
	installRelease,
	IntegrityError,
	NoPrebuildError,
	type Packument,
	prebuildName,
	releaseVersions,
	removeStaleStaging,
} from '../src/install.ts';
import {
	existsSync,
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	utimesSync,
	writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

const darwin = { os: 'darwin', arch: 'arm64', libc: null } as const;

describe('versions and prebuilds', () => {
	it('accepts only stable versions', () => {
		expect(() => assertStableVersion('2.14.0')).not.toThrow();
		for (const bad of ['2.14', '2.14.0-beta.1', '../2.14.0', '2.14.0 ', 'latest']) {
			expect(() => assertStableVersion(bad)).toThrow(/stable/);
		}
	});

	it('names the platform prebuild package', () => {
		expect(prebuildName(darwin)).toBe('@harperfast/rocksdb-js-darwin-arm64');
		expect(prebuildName({ os: 'linux', arch: 'x64', libc: 'musl' })).toBe(
			'@harperfast/rocksdb-js-linux-x64-musl'
		);
		expect(prebuildName({ os: 'win32', arch: 'x64', libc: null })).toBe(
			'@harperfast/rocksdb-js-win32-x64'
		);
	});

	it('lists stable releases oldest first and checks for a prebuild', () => {
		const packument = {
			name: '@harperfast/rocksdb-js',
			versions: {
				'2.10.0': { version: '2.10.0', dist: { integrity: 'a', tarball: '' } },
				'2.9.1': {
					version: '2.9.1',
					dist: { integrity: 'b', tarball: '' },
					optionalDependencies: { '@harperfast/rocksdb-js-darwin-arm64': '2.9.1' },
				},
				'3.0.0-rc.1': { version: '3.0.0-rc.1', dist: { integrity: 'c', tarball: '' } },
			},
		} as Packument;
		expect(releaseVersions(packument)).toEqual(['2.9.1', '2.10.0']);
		expect(hasPrebuild(packument, '2.9.1', darwin)).toBe(true);
		expect(hasPrebuild(packument, '2.10.0', darwin)).toBe(false);
	});

	it('resolves features by release', () => {
		expect(featuresFor('2.14.0')).toEqual(['verificationTable', 'compression']);
		expect(featuresFor('2.16.0')).toEqual([
			'verificationTable',
			'compression',
			'getMany',
			'logPosition',
		]);
		expect(featuresFor('2.1.0')).toEqual([]);
	});
});

describe('installRelease', () => {
	let dir: string;
	const version = '2.14.0';
	const prebuild = '@harperfast/rocksdb-js-darwin-arm64';
	const packument: Packument = {
		name: '@harperfast/rocksdb-js',
		versions: {
			[version]: {
				version,
				dist: { integrity: 'sha512-root', tarball: '' },
				optionalDependencies: { [prebuild]: version },
			},
		},
	};
	const prebuildFetch = (async () =>
		new Response(
			JSON.stringify({
				name: prebuild,
				versions: { [version]: { version, dist: { integrity: 'sha512-prebuild', tarball: '' } } },
			})
		)) as unknown as typeof fetch;

	beforeEach(() => {
		dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-install-'));
	});

	afterEach(() => {
		if (dir) {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	/** Stands in for `npm install`: lays down the package and the lockfile npm would write. */
	function fakeNpm(rootIntegrity: string) {
		const calls: string[][] = [];
		const npm = (args: string[], cwd: string) => {
			calls.push(args);
			const packageDir = join(cwd, 'node_modules', '@harperfast', 'rocksdb-js');
			mkdirSync(join(packageDir, 'dist'), { recursive: true });
			writeFileSync(
				join(packageDir, 'package.json'),
				JSON.stringify({ exports: { '.': { import: { default: './dist/index.mjs' } } } })
			);
			writeFileSync(join(packageDir, 'dist', 'index.mjs'), '');
			mkdirSync(join(cwd, 'node_modules', prebuild), { recursive: true });
			writeFileSync(join(cwd, 'node_modules', prebuild, 'rocksdb-js.node'), '');
			writeFileSync(
				join(cwd, 'node_modules', '.package-lock.json'),
				JSON.stringify({
					packages: {
						'node_modules/@harperfast/rocksdb-js': { integrity: rootIntegrity },
						[`node_modules/${prebuild}`]: { integrity: 'sha512-prebuild' },
					},
				})
			);
		};
		return { npm, calls };
	}

	function seedCache(integrity: string): string {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		const releaseDir = join(paths.versionsDir, version);
		const packageDir = join(releaseDir, 'node_modules', '@harperfast', 'rocksdb-js');
		mkdirSync(join(packageDir, 'dist'), { recursive: true });
		writeFileSync(
			join(packageDir, 'package.json'),
			JSON.stringify({ exports: { '.': { import: { default: './dist/index.mjs' } } } })
		);
		writeFileSync(join(packageDir, 'dist', 'index.mjs'), '');
		mkdirSync(join(releaseDir, 'node_modules', prebuild), { recursive: true });
		writeFileSync(join(releaseDir, 'node_modules', prebuild, 'rocksdb-js.node'), '');
		writeFileSync(
			join(releaseDir, 'node_modules', '.package-lock.json'),
			JSON.stringify({
				packages: {
					'node_modules/@harperfast/rocksdb-js': { integrity },
					[`node_modules/${prebuild}`]: { integrity: 'sha512-prebuild' },
				},
			})
		);
		writeFileSync(
			join(releaseDir, 'install.json'),
			JSON.stringify({
				version,
				integrity,
				prebuild: { name: prebuild, version, integrity: 'sha512-prebuild' },
			})
		);
		return join(packageDir, 'dist', 'index.mjs');
	}

	it('reuses a cached install whose record matches the registry', async () => {
		const modulePath = seedCache('sha512-root');
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		await expect(
			installRelease(version, paths, darwin, { packument, fetch: prebuildFetch })
		).resolves.toEqual({
			version,
			integrity: 'sha512-root',
			prebuild: { name: prebuild, version, integrity: 'sha512-prebuild' },
			modulePath,
		});
	});

	it('refuses a release without a prebuild for the platform', async () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		await expect(
			installRelease(version, paths, { os: 'linux', arch: 'x64', libc: 'glibc' }, { packument })
		).rejects.toBeInstanceOf(NoPrebuildError);
	});

	it('rejects a version string before using it in a path', async () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		await expect(installRelease('../../etc', paths, darwin, { packument })).rejects.toThrow(
			/stable/
		);
	});

	it('replaces an interrupted install instead of reusing it', async () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		const releaseDir = join(paths.versionsDir, version);
		mkdirSync(join(releaseDir, 'node_modules'), { recursive: true });
		writeFileSync(join(releaseDir, 'partial'), '');
		const { npm, calls } = fakeNpm('sha512-root');
		const installed = await installRelease(version, paths, darwin, {
			packument,
			fetch: prebuildFetch,
			npm,
		});
		expect(calls).toHaveLength(1);
		expect(calls[0]).toContain('--ignore-scripts');
		expect(existsSync(join(releaseDir, 'partial'))).toBe(false);
		expect(JSON.parse(readFileSync(join(releaseDir, 'install.json'), 'utf8'))).toMatchObject({
			integrity: 'sha512-root',
		});
		expect(installed.modulePath).toBe(
			join(releaseDir, 'node_modules', '@harperfast', 'rocksdb-js', 'dist', 'index.mjs')
		);
		expect(readdirSync(paths.versionsDir)).toEqual([version]);
	});

	it('publishes nothing when the installed integrity differs from the registry', async () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		const { npm } = fakeNpm('sha512-tampered');
		await expect(
			installRelease(version, paths, darwin, { packument, fetch: prebuildFetch, npm })
		).rejects.toBeInstanceOf(IntegrityError);
		expect(readdirSync(paths.versionsDir)).toEqual([]);
	});

	it('removes staging directories older than an install can run', () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		const stale = join(paths.versionsDir, '.staging-2.14.0-old');
		const fresh = join(paths.versionsDir, '.staging-2.14.0-new');
		mkdirSync(stale, { recursive: true });
		mkdirSync(fresh, { recursive: true });
		const hourAgo = new Date(Date.now() - 60 * 60_000);
		utimesSync(stale, hourAgo, hourAgo);
		removeStaleStaging(paths.versionsDir);
		expect(readdirSync(paths.versionsDir)).toEqual(['.staging-2.14.0-new']);
	});

	it('reinstalls a cached release whose native binary is missing', async () => {
		seedCache('sha512-root');
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		rmSync(join(paths.versionsDir, version, 'node_modules', prebuild, 'rocksdb-js.node'));
		const { npm, calls } = fakeNpm('sha512-root');
		await installRelease(version, paths, darwin, { packument, fetch: prebuildFetch, npm });
		expect(calls).toHaveLength(1);
		expect(
			existsSync(join(paths.versionsDir, version, 'node_modules', prebuild, 'rocksdb-js.node'))
		).toBe(true);
	});

	it('reinstalls a cached release whose lockfile disagrees with its record', async () => {
		seedCache('sha512-root');
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		writeFileSync(
			join(paths.versionsDir, version, 'node_modules', '.package-lock.json'),
			JSON.stringify({ packages: {} })
		);
		const { npm, calls } = fakeNpm('sha512-root');
		await installRelease(version, paths, darwin, { packument, fetch: prebuildFetch, npm });
		expect(calls).toHaveLength(1);
	});
});
