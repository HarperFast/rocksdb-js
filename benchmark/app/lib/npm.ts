import { PACKAGE_NAME, prebuildName, STABLE_VERSION, type ProfileFields } from '../shared/rules.ts';
import { ApiError, UpstreamError } from './errors.ts';
import { type Fetch, fetchBounded, isRecord, parseJsonBody } from './http.ts';
import { readTarEntry, TarballError, type TarLimits } from './tarball.ts';
import { createHash } from 'node:crypto';

export const SUITE_PACKAGE = '@harperfast/rocksdb-js-bench';

const TIMEOUT_MS = 15_000;
const MAX_VERSION_DOCUMENT_BYTES = 1024 * 1024;
const MAX_TARBALL_BYTES = 32 * 1024 * 1024;
const SUITE_TAR_LIMITS: TarLimits = {
	maxEntries: 10_000,
	maxTotalBytes: 256 * 1024 * 1024,
	maxEntryBytes: 4 * 1024 * 1024,
};

/** The fields of a registry version document (`GET /<name>/<version>`) the checks read. */
export interface RegistryVersion {
	name: string;
	version: string;
	integrity: string;
	tarball: string;
	optionalDependencies: Record<string, string>;
	os: string[] | undefined;
	cpu: string[] | undefined;
	libc: string[] | undefined;
}

export interface NpmClient {
	registry: URL;
	/** The version document, or undefined when the registry has no such version. */
	version(name: string, version: string): Promise<RegistryVersion | undefined>;
	tarball(url: URL): Promise<Buffer>;
}

function stringList(value: unknown): string[] | undefined {
	return Array.isArray(value) && value.every((item) => typeof item === 'string')
		? value
		: undefined;
}

function parseVersionDocument(value: unknown, what: string): RegistryVersion {
	const dist = isRecord(value) ? value.dist : undefined;
	if (
		!isRecord(value) ||
		typeof value.name !== 'string' ||
		typeof value.version !== 'string' ||
		!isRecord(dist) ||
		typeof dist.integrity !== 'string' ||
		typeof dist.tarball !== 'string'
	) {
		throw new UpstreamError(`${what} returned an unexpected version document`);
	}
	const optional = isRecord(value.optionalDependencies) ? value.optionalDependencies : {};
	return {
		name: value.name,
		version: value.version,
		integrity: dist.integrity,
		tarball: dist.tarball,
		optionalDependencies: Object.fromEntries(
			Object.entries(optional).filter(
				(entry): entry is [string, string] => typeof entry[1] === 'string'
			)
		),
		os: stringList(value.os),
		cpu: stringList(value.cpu),
		libc: stringList(value.libc),
	};
}

/**
 * Reads single version documents rather than whole packuments, so a response is bounded by one
 * version's metadata however many versions a package publishes.
 */
export function createNpmClient(registry: URL, doFetch?: Fetch): NpmClient {
	return {
		registry,
		async version(name, version) {
			if (!STABLE_VERSION.test(version)) {
				throw new TypeError(`Not a stable version: ${version}`);
			}
			const url = new URL(`${name.replace('/', '%2f')}/${version}`, registry);
			const what = `npm ${name}@${version}`;
			const response = await fetchBounded(
				url,
				{ headers: { accept: 'application/json' } },
				{ timeoutMs: TIMEOUT_MS, maxBytes: MAX_VERSION_DOCUMENT_BYTES },
				doFetch
			);
			if (response.status === 404) {
				return undefined;
			}
			if (response.status !== 200) {
				throw new UpstreamError(`${what} returned HTTP ${response.status}`);
			}
			return parseVersionDocument(parseJsonBody(response, what), what);
		},
		async tarball(url) {
			const response = await fetchBounded(
				url,
				{ headers: { accept: 'application/octet-stream' } },
				{ timeoutMs: TIMEOUT_MS * 2, maxBytes: MAX_TARBALL_BYTES },
				doFetch
			);
			if (response.status !== 200) {
				throw new UpstreamError(`npm tarball ${url.pathname} returned HTTP ${response.status}`);
			}
			return response.body;
		},
	};
}

export function sha512Integrity(bytes: Buffer): string {
	return `sha512-${createHash('sha512').update(bytes).digest('base64')}`;
}

export interface ReleaseClaim {
	rocksdbJs: {
		version: string;
		integrity: string;
		prebuild: { name: string; version: string; integrity: string };
	};
	machine: Pick<ProfileFields, 'os' | 'arch' | 'libc'>;
}

function unverified(code: string, message: string): ApiError {
	return new ApiError(422, code, message);
}

/**
 * Checks the claimed rocksdb-js release against npm: published, root integrity equal to the
 * registry's, and the prebuild the root lists for the claimed machine, at that version, with equal
 * integrity and an `os`/`cpu`/`libc` that match the machine. A Linux machine with no detected libc
 * counts as glibc, as the CLI maps it (`prebuildName`).
 */
export async function verifyRelease(npm: NpmClient, claim: ReleaseClaim): Promise<void> {
	const { rocksdbJs, machine } = claim;
	const release = await npm.version(PACKAGE_NAME, rocksdbJs.version);
	if (!release || release.name !== PACKAGE_NAME || release.version !== rocksdbJs.version) {
		throw unverified(
			'release-unpublished',
			`${PACKAGE_NAME}@${rocksdbJs.version} is not published`
		);
	}
	if (release.integrity !== rocksdbJs.integrity) {
		throw unverified(
			'integrity-mismatch',
			`${PACKAGE_NAME}@${rocksdbJs.version} integrity differs from the registry's`
		);
	}
	const expected = prebuildName(machine);
	const { prebuild } = rocksdbJs;
	if (prebuild.name !== expected) {
		throw unverified(
			'prebuild-mismatch',
			`The claimed machine loads ${expected}, not ${prebuild.name}`
		);
	}
	const listed = release.optionalDependencies[expected];
	if (listed !== prebuild.version) {
		throw unverified(
			'prebuild-mismatch',
			listed
				? `${PACKAGE_NAME}@${rocksdbJs.version} lists ${expected}@${listed}, not ${prebuild.version}`
				: `${PACKAGE_NAME}@${rocksdbJs.version} has no ${expected} prebuild`
		);
	}
	const published = await npm.version(expected, prebuild.version);
	if (!published || published.name !== expected || published.version !== prebuild.version) {
		throw unverified('prebuild-mismatch', `${expected}@${prebuild.version} is not published`);
	}
	if (published.integrity !== prebuild.integrity) {
		throw unverified(
			'integrity-mismatch',
			`${expected}@${prebuild.version} integrity differs from the registry's`
		);
	}
	const libc = machine.os === 'linux' ? (machine.libc ?? 'glibc') : undefined;
	if (
		!published.os?.includes(machine.os) ||
		!published.cpu?.includes(machine.arch) ||
		(libc !== undefined && !published.libc?.includes(libc))
	) {
		throw unverified(
			'prebuild-mismatch',
			`${expected}@${prebuild.version} does not declare the claimed platform`
		);
	}
}

export interface FetchedSuite {
	integrity: string;
	/** The raw `package/dist/manifest.json`, parsed but not yet validated. */
	manifest: unknown;
}

/**
 * Downloads the published suite tarball for `version`, verifies it against the registry's SHA-512
 * integrity, and reads `package/dist/manifest.json` from it under the archive caps. The tarball must
 * be served by the configured registry, so registry metadata cannot point the fetch anywhere else.
 */
export async function fetchSuiteManifest(npm: NpmClient, version: string): Promise<FetchedSuite> {
	const published = await npm.version(SUITE_PACKAGE, version);
	if (!published || published.name !== SUITE_PACKAGE || published.version !== version) {
		throw unverified('suite-unpublished', `${SUITE_PACKAGE}@${version} is not published`);
	}
	if (!published.integrity.startsWith('sha512-')) {
		throw new UpstreamError(`npm lists no SHA-512 integrity for ${SUITE_PACKAGE}@${version}`);
	}
	let tarballUrl: URL;
	try {
		tarballUrl = new URL(published.tarball);
	} catch {
		throw new UpstreamError(`npm lists an invalid tarball URL for ${SUITE_PACKAGE}@${version}`);
	}
	if (tarballUrl.origin !== npm.registry.origin) {
		throw new UpstreamError(`npm serves ${SUITE_PACKAGE}@${version} from another origin`);
	}
	const archive = await npm.tarball(tarballUrl);
	if (sha512Integrity(archive) !== published.integrity) {
		throw new UpstreamError(`The ${SUITE_PACKAGE}@${version} tarball does not match its integrity`);
	}
	let entry: Buffer | undefined;
	try {
		entry = await readTarEntry(archive, 'package/dist/manifest.json', SUITE_TAR_LIMITS);
	} catch (error) {
		if (error instanceof TarballError) {
			throw unverified('suite-invalid', `${SUITE_PACKAGE}@${version}: ${error.message}`);
		}
		throw error;
	}
	if (!entry) {
		throw unverified('suite-invalid', `${SUITE_PACKAGE}@${version} has no benchmark manifest`);
	}
	let manifest: unknown;
	try {
		manifest = JSON.parse(entry.toString('utf8'));
	} catch {
		throw unverified('suite-invalid', `${SUITE_PACKAGE}@${version} has an unreadable manifest`);
	}
	return { integrity: published.integrity, manifest };
}
