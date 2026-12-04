import { childEnv, type Paths } from './config.ts';
import type { Machine } from './machine.ts';
import { spawnSync } from 'node:child_process';
import {
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	renameSync,
	rmSync,
	writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import semver from 'semver';

export const PACKAGE_NAME = '@harperfast/rocksdb-js';
const REGISTRY = 'https://registry.npmjs.org/';
const FETCH_TIMEOUT_MS = 30_000;
const INSTALL_TIMEOUT_MS = 10 * 60_000;

interface PackumentVersion {
	version: string;
	dist: { integrity: string; tarball: string };
	optionalDependencies?: Record<string, string>;
}

export interface Packument {
	name: string;
	versions: Record<string, PackumentVersion>;
}

export interface InstalledRelease {
	version: string;
	integrity: string;
	prebuild: { name: string; version: string; integrity: string };
	/** Absolute path of the release's ESM entry point. */
	modulePath: string;
}

export class NoPrebuildError extends Error {
	constructor(version: string, prebuild: string) {
		super(`${PACKAGE_NAME}@${version} has no prebuild for this platform (${prebuild})`);
		this.name = 'NoPrebuildError';
	}
}

export class IntegrityError extends Error {
	constructor(name: string, expected: string, actual: string | undefined) {
		super(`${name} installed with integrity ${actual ?? '(none)'}; the registry lists ${expected}`);
		this.name = 'IntegrityError';
	}
}

export function assertStableVersion(version: string): void {
	if (!/^\d+\.\d+\.\d+$/.test(version)) {
		throw new Error(`Not a stable release version: ${JSON.stringify(version)}`);
	}
}

export async function fetchPackument(
	name: string,
	doFetch: typeof fetch = fetch
): Promise<Packument> {
	const url = new URL(name.replace('/', '%2f'), REGISTRY);
	const response = await doFetch(url, {
		headers: { accept: 'application/vnd.npm.install-v1+json' },
		signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
	});
	if (!response.ok) {
		throw new Error(`Registry lookup for ${name} failed: HTTP ${response.status}`);
	}
	return (await response.json()) as Packument;
}

/** Stable releases, oldest first. */
export function releaseVersions(packument: Packument): string[] {
	return Object.keys(packument.versions)
		.filter((version) => /^\d+\.\d+\.\d+$/.test(version))
		.sort(semver.compare);
}

export function prebuildName(machine: Pick<Machine, 'os' | 'arch' | 'libc'>): string {
	const libc = machine.os === 'linux' ? `-${machine.libc ?? 'glibc'}` : '';
	return `${PACKAGE_NAME}-${machine.os}-${machine.arch}${libc}`;
}

export function hasPrebuild(
	packument: Packument,
	version: string,
	machine: Pick<Machine, 'os' | 'arch' | 'libc'>
): boolean {
	return Boolean(packument.versions[version]?.optionalDependencies?.[prebuildName(machine)]);
}

function readJson(path: string): any {
	return JSON.parse(readFileSync(path, 'utf8'));
}

function moduleEntry(packageDir: string): string {
	const pkg = readJson(join(packageDir, 'package.json'));
	const target = pkg.exports?.['.']?.import;
	const relative = typeof target === 'string' ? target : (target?.default ?? pkg.module);
	if (typeof relative !== 'string') {
		throw new Error(`Cannot find the ESM entry point of ${packageDir}`);
	}
	return join(packageDir, relative);
}

function isValidInstall(dir: string, expected: Omit<InstalledRelease, 'modulePath'>): boolean {
	try {
		const record = readJson(join(dir, 'install.json'));
		return (
			record.version === expected.version &&
			record.integrity === expected.integrity &&
			record.prebuild?.integrity === expected.prebuild.integrity &&
			existsSync(moduleEntry(join(dir, 'node_modules', PACKAGE_NAME)))
		);
	} catch {
		return false;
	}
}

function runNpm(args: string[], cwd: string): void {
	const windows = process.platform === 'win32';
	const result = spawnSync(windows ? 'npm.cmd' : 'npm', args, {
		cwd,
		encoding: 'utf8',
		env: childEnv(),
		shell: windows,
		timeout: INSTALL_TIMEOUT_MS,
	});
	if (result.error) {
		throw new Error(`Could not run npm: ${result.error.message}`);
	}
	if (result.status !== 0) {
		throw new Error(
			`npm ${args[0]} failed (exit ${result.status}): ${result.stderr.trim().slice(-2000)}`
		);
	}
}

/**
 * Installs a published release into the version cache. The install runs with scripts disabled in a
 * private staging directory; the root package and its platform prebuild are checked against the
 * registry's integrity before the directory is renamed into place, so an interrupted or tampered
 * install is never reused.
 */
export async function installRelease(
	version: string,
	paths: Paths,
	machine: Pick<Machine, 'os' | 'arch' | 'libc'>,
	options: { packument?: Packument; fetch?: typeof fetch } = {}
): Promise<InstalledRelease> {
	assertStableVersion(version);
	const packument = options.packument ?? (await fetchPackument(PACKAGE_NAME, options.fetch));
	const release = packument.versions[version];
	if (!release) {
		throw new Error(`${PACKAGE_NAME}@${version} is not published`);
	}
	const prebuild = prebuildName(machine);
	const prebuildVersion = release.optionalDependencies?.[prebuild];
	if (!prebuildVersion) {
		throw new NoPrebuildError(version, prebuild);
	}
	assertStableVersion(prebuildVersion);
	const prebuildIntegrity = (await fetchPackument(prebuild, options.fetch)).versions[
		prebuildVersion
	]?.dist.integrity;
	if (!prebuildIntegrity) {
		throw new Error(`${prebuild}@${prebuildVersion} is not published`);
	}
	const expected = {
		version,
		integrity: release.dist.integrity,
		prebuild: { name: prebuild, version: prebuildVersion, integrity: prebuildIntegrity },
	};

	const dir = join(paths.versionsDir, version);
	const installed = () => ({
		...expected,
		modulePath: moduleEntry(join(dir, 'node_modules', PACKAGE_NAME)),
	});
	if (isValidInstall(dir, expected)) {
		return installed();
	}
	rmSync(dir, { recursive: true, force: true });

	mkdirSync(paths.versionsDir, { recursive: true });
	const staging = mkdtempSync(join(paths.versionsDir, `.staging-${version}-`));
	try {
		writeFileSync(
			join(staging, 'package.json'),
			JSON.stringify({ name: 'rocksdb-js-bench-release', private: true })
		);
		runNpm(
			[
				'install',
				`${PACKAGE_NAME}@${version}`,
				'--ignore-scripts',
				'--no-audit',
				'--no-fund',
				'--omit=dev',
				`--registry=${REGISTRY}`,
			],
			staging
		);
		const lock = readJson(join(staging, 'node_modules', '.package-lock.json')).packages ?? {};
		const rootIntegrity = lock[`node_modules/${PACKAGE_NAME}`]?.integrity;
		if (rootIntegrity !== expected.integrity) {
			throw new IntegrityError(PACKAGE_NAME, expected.integrity, rootIntegrity);
		}
		const installedPrebuild = lock[`node_modules/${prebuild}`]?.integrity;
		if (installedPrebuild !== prebuildIntegrity) {
			throw new IntegrityError(prebuild, prebuildIntegrity, installedPrebuild);
		}
		writeFileSync(join(staging, 'install.json'), JSON.stringify(expected, null, '\t'));
		try {
			renameSync(staging, dir);
		} catch (error) {
			// A concurrent install of the same version finished first; use it if it is valid.
			if (!isValidInstall(dir, expected)) {
				throw error;
			}
		}
	} finally {
		rmSync(staging, { recursive: true, force: true });
	}
	return installed();
}
