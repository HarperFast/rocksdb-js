import { childEnv, type Paths } from './config.ts';
import type { Machine } from './machine.ts';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
	existsSync,
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	renameSync,
	rmSync,
	statSync,
	writeFileSync,
} from 'node:fs';
import { join, sep } from 'node:path';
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

/** The integrity npm recorded for each package it installed into `dir`. */
function lockIntegrities(dir: string): Record<string, string | undefined> {
	const packages = readJson(join(dir, 'node_modules', '.package-lock.json')).packages ?? {};
	return Object.fromEntries(
		Object.entries(packages).map(([path, entry]) => [path, (entry as any)?.integrity])
	);
}

function hasNativeBinary(packageDir: string): boolean {
	return readdirSync(packageDir, { recursive: true }).some((name) =>
		String(name).endsWith('.node')
	);
}

/** SHA-256 of every file in the release's own packages (the JS and the native binary). */
function hashPackages(dir: string, packages: readonly string[]): Record<string, string> {
	const hashes: Record<string, string> = {};
	for (const name of packages) {
		const packageDir = join(dir, 'node_modules', name);
		for (const file of readdirSync(packageDir, { recursive: true }).map(String).sort()) {
			const path = join(packageDir, file);
			if (statSync(path).isFile()) {
				const key = `${name}/${file.split(sep).join('/')}`;
				hashes[key] = createHash('sha256').update(readFileSync(path)).digest('hex');
			}
		}
	}
	return hashes;
}

function sameHashes(a: Record<string, string> | undefined, b: Record<string, string>): boolean {
	const keys = Object.keys(b);
	return (
		a !== undefined &&
		Object.keys(a).length === keys.length &&
		keys.every((key) => a[key] === b[key])
	);
}

/**
 * A cached install is reused only when its record, npm's lockfile entries and the files on disk all
 * still match the registry: the record alone would not notice an edited or half-deleted cache.
 */
function isValidInstall(dir: string, expected: Omit<InstalledRelease, 'modulePath'>): boolean {
	try {
		const record = readJson(join(dir, 'install.json'));
		const locked = lockIntegrities(dir);
		const prebuild = expected.prebuild.name;
		return (
			record.version === expected.version &&
			record.integrity === expected.integrity &&
			record.prebuild?.integrity === expected.prebuild.integrity &&
			locked[`node_modules/${PACKAGE_NAME}`] === expected.integrity &&
			locked[`node_modules/${prebuild}`] === expected.prebuild.integrity &&
			existsSync(moduleEntry(join(dir, 'node_modules', PACKAGE_NAME))) &&
			hasNativeBinary(join(dir, 'node_modules', prebuild)) &&
			sameHashes(record.files, hashPackages(dir, [PACKAGE_NAME, prebuild]))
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
 * Removes staging directories a crashed or killed install left behind. One younger than the install
 * timeout may belong to an install still running in another process, so it is kept.
 */
export function removeStaleStaging(versionsDir: string, now: number = Date.now()): void {
	let entries: string[];
	try {
		entries = readdirSync(versionsDir);
	} catch {
		return;
	}
	for (const name of entries.filter((entry) => entry.startsWith('.staging-'))) {
		const path = join(versionsDir, name);
		try {
			if (now - statSync(path).mtimeMs > INSTALL_TIMEOUT_MS) {
				rmSync(path, { recursive: true, force: true });
			}
		} catch {
			// Removed by another process meanwhile.
		}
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
	options: {
		packument?: Packument;
		fetch?: typeof fetch;
		/** Runs npm in a directory; replaced in tests. */
		npm?: (args: string[], cwd: string) => void;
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
	removeStaleStaging(paths.versionsDir);
	const staging = mkdtempSync(join(paths.versionsDir, `.staging-${version}-`));
	try {
		writeFileSync(
			join(staging, 'package.json'),
			JSON.stringify({ name: 'rocksdb-js-bench-release', private: true })
		);
		(options.npm ?? runNpm)(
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
		const locked = lockIntegrities(staging);
		const rootIntegrity = locked[`node_modules/${PACKAGE_NAME}`];
		if (rootIntegrity !== expected.integrity) {
			throw new IntegrityError(PACKAGE_NAME, expected.integrity, rootIntegrity);
		}
		const installedPrebuild = locked[`node_modules/${prebuild}`];
		if (installedPrebuild !== prebuildIntegrity) {
			throw new IntegrityError(prebuild, prebuildIntegrity, installedPrebuild);
		}
		if (!hasNativeBinary(join(staging, 'node_modules', prebuild))) {
			throw new Error(`${prebuild}@${prebuildVersion} installed without a native binary`);
		}
		writeFileSync(
			join(staging, 'install.json'),
			JSON.stringify(
				{ ...expected, files: hashPackages(staging, [PACKAGE_NAME, prebuild]) },
				null,
				'\t'
			)
		);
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
