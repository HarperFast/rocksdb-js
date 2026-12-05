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
	removeLeftoverInstalls,
} from '../src/install.ts';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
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
						[`node_modules/${prebuild}`]: { version, integrity: 'sha512-prebuild' },
						'node_modules/msgpackr': { version: '2.1.4', integrity: 'sha512-msgpackr' },
					},
				})
			);
		};
		return { npm, calls };
	}

	it('installs into a fresh private directory after checking integrity', async () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		const { npm, calls } = fakeNpm('sha512-root');
		const first = await installRelease(version, paths, darwin, {
			packument,
			fetch: prebuildFetch,
			npm,
		});
		const second = await installRelease(version, paths, darwin, {
			packument,
			fetch: prebuildFetch,
			npm,
		});
		expect(calls).toHaveLength(2);
		expect(calls[0]).toContain('--ignore-scripts');
		expect(first).toMatchObject({
			version,
			integrity: 'sha512-root',
			prebuild: { name: prebuild, version, integrity: 'sha512-prebuild' },
			dependencies: { msgpackr: { version: '2.1.4', integrity: 'sha512-msgpackr' } },
		});
		expect(second.dir).not.toBe(first.dir);
		expect(first.modulePath).toBe(
			join(first.dir, 'node_modules', '@harperfast', 'rocksdb-js', 'dist', 'index.mjs')
		);
		expect(readdirSync(paths.installsDir).sort()).toEqual(
			[first.dir, second.dir].map((path) => basename(path)).sort()
		);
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

	it('removes the install when the installed integrity differs from the registry', async () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		const { npm } = fakeNpm('sha512-tampered');
		await expect(
			installRelease(version, paths, darwin, { packument, fetch: prebuildFetch, npm })
		).rejects.toBeInstanceOf(IntegrityError);
		expect(readdirSync(paths.installsDir)).toEqual([]);
	});

	it('removes the install when the prebuild has no native binary', async () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		const { npm } = fakeNpm('sha512-root');
		const withoutBinary = (args: string[], cwd: string) => {
			npm(args, cwd);
			rmSync(join(cwd, 'node_modules', prebuild, 'rocksdb-js.node'));
		};
		await expect(
			installRelease(version, paths, darwin, {
				packument,
				fetch: prebuildFetch,
				npm: withoutBinary,
			})
		).rejects.toThrow(/native binary/);
		expect(readdirSync(paths.installsDir)).toEqual([]);
	});

	it('removes installs a killed run left behind', () => {
		const paths = resolvePaths({ XDG_CACHE_HOME: dir }, 'linux', dir);
		mkdirSync(join(paths.installsDir, '2.14.0-abc', 'node_modules'), { recursive: true });
		removeLeftoverInstalls(paths.installsDir);
		expect(existsSync(paths.installsDir)).toBe(false);
		expect(() => removeLeftoverInstalls(paths.installsDir)).not.toThrow();
	});
});
