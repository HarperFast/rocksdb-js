import { resolvePaths } from '../src/config.ts';
import { featuresFor } from '../src/features.ts';
import {
	assertStableVersion,
	hasPrebuild,
	installRelease,
	NoPrebuildError,
	type Packument,
	prebuildName,
	releaseVersions,
} from '../src/install.ts';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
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
		rmSync(dir, { recursive: true, force: true });
	});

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
});
