import { childMayBeRunning, runChild } from './child.ts';
import { childEnv, type Paths } from './config.ts';
import type { Machine } from './machine.ts';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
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
	/**
	 * Every other package npm resolved, keyed by its path under `node_modules`. A release's own
	 * dependencies float within its semver ranges, so this is what the run actually loaded.
	 */
	dependencies: Record<string, LockedPackage>;
	/** The private install directory; remove it once nothing loads from it. */
	dir: string;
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

export interface LockedPackage {
	version: string;
	integrity: string;
}

function readLock(dir: string): Record<string, Partial<LockedPackage>> {
	return readJson(join(dir, 'node_modules', '.package-lock.json')).packages ?? {};
}

function lockedDependencies(
	locked: Record<string, Partial<LockedPackage>>,
	exclude: readonly string[]
): Record<string, LockedPackage> {
	const dependencies: Record<string, LockedPackage> = {};
	for (const [path, entry] of Object.entries(locked)) {
		const name = path.replace(/^node_modules\//, '');
		if (path === name || exclude.includes(name)) {
			continue;
		}
		if (typeof entry.version !== 'string' || typeof entry.integrity !== 'string') {
			throw new Error(`npm recorded no version or integrity for ${path}`);
		}
		dependencies[name] = { version: entry.version, integrity: entry.integrity };
	}
	return dependencies;
}

function hasNativeBinary(packageDir: string): boolean {
	return readdirSync(packageDir, { recursive: true }).some((name) =>
		String(name).endsWith('.node')
	);
}

/** Runs asynchronously so a signal handler can stop it (`stopActiveChild`). */
async function runNpm(args: string[], cwd: string): Promise<void> {
	const windows = process.platform === 'win32';
	let outcome;
	try {
		outcome = await runChild(
			windows ? 'npm.cmd' : 'npm',
			args,
			{ cwd, env: childEnv(), shell: windows, stdio: ['ignore', 'ignore', 'inherit'] },
			INSTALL_TIMEOUT_MS
		);
	} catch (error) {
		throw new Error(`Could not run npm: ${(error as Error).message}`);
	}
	if (childMayBeRunning()) {
		throw new Error('npm left a process that could not be confirmed stopped');
	}
	if (outcome.timedOut || outcome.code !== 0) {
		const status = outcome.timedOut ? 'timed out' : `exit ${outcome.code ?? outcome.signal}`;
		throw new Error(`npm ${args[0]} failed (${status}); its errors are above`);
	}
}

/**
 * Removes installs a crashed or killed run left behind. Call it only while holding the run lock
 * (`acquireRunLock`): every install belongs to the run that holds it, so any found then is stale.
 */
export function removeLeftoverInstalls(installsDir: string): void {
	rmSync(installsDir, { recursive: true, force: true });
}

/**
 * Installs a published release into a fresh private directory, with scripts disabled, and checks the
 * root package and its platform prebuild against the registry's integrity. Nothing is reused between
 * runs, so there is no cache to validate; the caller removes `dir` once the benchmark process that
 * loads it has exited.
 */
export async function installRelease(
	version: string,
	paths: Paths,
	machine: Pick<Machine, 'os' | 'arch' | 'libc'>,
	options: {
		packument?: Packument;
		fetch?: typeof fetch;
		/** Runs npm in a directory; replaced in tests. */
		npm?: (args: string[], cwd: string) => void | Promise<void>;
	} = {}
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

	mkdirSync(paths.installsDir, { recursive: true });
	const dir = mkdtempSync(join(paths.installsDir, `${version}-`));
	try {
		writeFileSync(
			join(dir, 'package.json'),
			JSON.stringify({ name: 'rocksdb-js-bench-release', private: true })
		);
		await (options.npm ?? runNpm)(
			[
				'install',
				`${PACKAGE_NAME}@${version}`,
				'--ignore-scripts',
				'--no-audit',
				'--no-fund',
				'--omit=dev',
				`--registry=${REGISTRY}`,
			],
			dir
		);
		const locked = readLock(dir);
		const rootIntegrity = locked[`node_modules/${PACKAGE_NAME}`]?.integrity;
		if (rootIntegrity !== release.dist.integrity) {
			throw new IntegrityError(PACKAGE_NAME, release.dist.integrity, rootIntegrity);
		}
		const installedPrebuild = locked[`node_modules/${prebuild}`]?.integrity;
		if (installedPrebuild !== prebuildIntegrity) {
			throw new IntegrityError(prebuild, prebuildIntegrity, installedPrebuild);
		}
		if (!hasNativeBinary(join(dir, 'node_modules', prebuild))) {
			throw new Error(`${prebuild}@${prebuildVersion} installed without a native binary`);
		}
		return {
			version,
			integrity: release.dist.integrity,
			prebuild: { name: prebuild, version: prebuildVersion, integrity: prebuildIntegrity },
			modulePath: moduleEntry(join(dir, 'node_modules', PACKAGE_NAME)),
			dependencies: lockedDependencies(locked, [PACKAGE_NAME, prebuild]),
			dir,
		};
	} catch (error) {
		if (!childMayBeRunning()) {
			try {
				rmSync(dir, { recursive: true, force: true, maxRetries: 3 });
			} catch {}
		}
		throw error;
	}
}
