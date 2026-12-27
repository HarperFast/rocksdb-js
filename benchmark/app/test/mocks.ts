import { INTEGRITY, RELEASE_VERSION, SUITE_VERSION, suiteManifest } from './fixtures.ts';
import { createHash, generateKeyPairSync, verify } from 'node:crypto';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { create } from 'tar';

interface MockResponse {
	status: number;
	body?: unknown;
	raw?: Buffer;
}

type Handler = (
	request: IncomingMessage,
	body: string,
	url: URL
) => MockResponse | undefined | Promise<MockResponse>;

export interface MockServer {
	url: string;
	close(): Promise<void>;
}

async function serve(handler: Handler): Promise<MockServer> {
	const server: Server = createServer(
		async (request: IncomingMessage, response: ServerResponse) => {
			const chunks: Buffer[] = [];
			for await (const chunk of request) {
				chunks.push(chunk as Buffer);
			}
			const url = new URL(request.url ?? '/', 'http://localhost');
			let result: MockResponse;
			try {
				result = (await handler(request, Buffer.concat(chunks).toString('utf8'), url)) ?? {
					status: 404,
					body: {},
				};
			} catch (error) {
				result = { status: 500, body: { message: String(error) } };
			}
			if (result.raw) {
				response.writeHead(result.status, { 'content-type': 'application/octet-stream' });
				response.end(result.raw);
				return;
			}
			response.writeHead(result.status, { 'content-type': 'application/json' });
			response.end(result.body === undefined ? undefined : JSON.stringify(result.body));
		}
	);
	await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
	const { port } = server.address() as AddressInfo;
	return {
		url: `http://127.0.0.1:${port}/`,
		close: () =>
			new Promise((resolve) => {
				server.closeAllConnections();
				server.close(() => resolve());
			}),
	};
}

export interface GithubAccount {
	id: number;
	login: string;
	membership: 'active' | 'pending' | 'none';
}

export const GITHUB_APP = {
	clientId: 'Iv23liTestClient',
	slug: 'rocksdb-js-bench-test',
	clientSecret: 'test-client-secret',
	installationId: '4242',
};

export interface GithubMock extends MockServer {
	privateKey: string;
	accounts: Map<number, GithubAccount>;
	/**
	 * Device-flow user tokens: token → account id and the client id of the App that issued it, and
	 * an `app` for the token check to report in place of that App's.
	 */
	userTokens: Map<string, { accountId: number; clientId: string; reportedApp?: unknown }>;
	revoked: string[];
	/** Installation tokens GitHub has minted, oldest first. */
	installationTokens: string[];
	/** Installation tokens GitHub refuses with 401 before they expire. */
	revokedInstallationTokens: Set<string>;
	/** Refuses every installation token with 401, as if each were revoked once minted. */
	refuseInstallationTokens: boolean;
	calls: string[];
	outage: boolean;
	/** Holds revocation responses until this many are waiting, then answers them together. */
	revocationBarrier: Barrier | undefined;
}

export class Barrier {
	readonly #count: number;
	readonly #waiting: Array<() => void> = [];

	constructor(count: number) {
		this.#count = count;
	}

	wait<T>(value: T): Promise<T> {
		return new Promise((resolve) => {
			this.#waiting.push(() => resolve(value));
			if (this.#waiting.length >= this.#count) {
				for (const release of this.#waiting.splice(0)) {
					release();
				}
			}
		});
	}
}

/** GitHub as the site uses it: token check and revocation, installation tokens, users, memberships. */
export async function startGithubMock(): Promise<GithubMock> {
	const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
	const basic = `Basic ${Buffer.from(`${GITHUB_APP.clientId}:${GITHUB_APP.clientSecret}`).toString('base64')}`;
	const state = {
		accounts: new Map<number, GithubAccount>(),
		userTokens: new Map<string, { accountId: number; clientId: string }>(),
		revoked: [] as string[],
		installationTokens: [] as string[],
		revokedInstallationTokens: new Set<string>(),
		refuseInstallationTokens: false,
		calls: [] as string[],
		outage: false,
		revocationBarrier: undefined as Barrier | undefined,
	};
	const verifyJwt = (authorization: string | undefined): boolean => {
		const [header, payload, signature] = (authorization ?? '').replace(/^Bearer /, '').split('.');
		if (!signature) {
			return false;
		}
		const valid = verify(
			'sha256',
			Buffer.from(`${header}.${payload}`),
			publicKey,
			Buffer.from(signature, 'base64url')
		);
		const claims = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
		// Timing against the real clock is mintAppJwt's unit test; tests here may run a fake clock.
		return valid && claims.iss === GITHUB_APP.clientId && claims.exp - claims.iat <= 600;
	};
	const server = await serve((request, body, url) => {
		const path = decodeURIComponent(url.pathname);
		state.calls.push(`${request.method} ${path}`);
		if (state.outage) {
			return { status: 503, body: { message: 'Service unavailable' } };
		}
		const appTokenPath = `/applications/${GITHUB_APP.clientId}/token`;
		if (path === appTokenPath || path.startsWith('/applications/')) {
			if (request.headers.authorization !== basic || path !== appTokenPath) {
				return { status: 404, body: { message: 'Not Found' } };
			}
			const accessToken = JSON.parse(body).access_token as string;
			const issued = state.userTokens.get(accessToken);
			if (request.method === 'DELETE') {
				state.revoked.push(accessToken);
				const response = issued ? { status: 204 } : { status: 404, body: {} };
				return state.revocationBarrier ? state.revocationBarrier.wait(response) : response;
			}
			if (
				!issued ||
				issued.clientId !== GITHUB_APP.clientId ||
				state.revoked.includes(accessToken)
			) {
				return { status: 404, body: { message: 'Not Found' } };
			}
			const account = state.accounts.get(issued.accountId)!;
			return {
				status: 200,
				body: {
					token: accessToken,
					user: { id: account.id, login: account.login },
					app: 'reportedApp' in issued ? issued.reportedApp : { client_id: GITHUB_APP.clientId },
				},
			};
		}
		if (/^\/app\/installations\/\d+\/access_tokens$/.test(path) && request.method === 'POST') {
			if (!verifyJwt(request.headers.authorization)) {
				return { status: 401, body: { message: 'Bad credentials' } };
			}
			const token = `ghs_installation${state.installationTokens.length}`;
			state.installationTokens.push(token);
			return {
				status: 201,
				body: { token, expires_at: new Date(Date.now() + 3_600_000).toISOString() },
			};
		}
		const bearer = request.headers.authorization?.replace(/^Bearer /, '') ?? '';
		if (
			state.refuseInstallationTokens ||
			!state.installationTokens.includes(bearer) ||
			state.revokedInstallationTokens.has(bearer)
		) {
			return { status: 401, body: { message: 'Bad credentials' } };
		}
		const user = /^\/user\/(\d+)$/.exec(path);
		if (user) {
			const account = state.accounts.get(Number(user[1]));
			return account
				? { status: 200, body: { id: account.id, login: account.login } }
				: { status: 404, body: {} };
		}
		const membership = /^\/orgs\/HarperFast\/memberships\/(.+)$/.exec(path);
		if (membership) {
			const account = [...state.accounts.values()].find(
				(candidate) => candidate.login === membership[1]
			);
			if (!account || account.membership === 'none') {
				return { status: 404, body: { message: 'Not Found' } };
			}
			return {
				status: 200,
				body: { state: account.membership, user: { id: account.id, login: account.login } },
			};
		}
		return undefined;
	});
	return Object.assign(state, server, {
		privateKey: privateKey.export({ type: 'pkcs8', format: 'pem' }).toString(),
	});
}

export interface RegistryVersionDocument {
	name: string;
	version: string;
	dist: { integrity: string; tarball: string };
	optionalDependencies?: Record<string, string>;
	os?: string[];
	cpu?: string[];
	libc?: string[] | null;
}

export interface NpmMock extends MockServer {
	/** Keyed by `name@version`. */
	versions: Map<string, RegistryVersionDocument>;
	tarballs: Map<string, Buffer>;
	calls: string[];
	/** Holds version-document responses until this many are waiting, then answers them together. */
	barrier: Barrier | undefined;
}

/** Packs `files` (paths relative to the archive root) into a gzipped tarball, as `npm pack` does. */
export async function packTarball(files: Record<string, string>): Promise<Buffer> {
	const dir = await mkdtemp(join(tmpdir(), 'bench-app-pack-'));
	try {
		for (const [path, content] of Object.entries(files)) {
			await mkdir(join(dir, path, '..'), { recursive: true });
			await writeFile(join(dir, path), content);
		}
		const chunks: Buffer[] = [];
		for await (const chunk of create(
			{ gzip: true, cwd: dir, portable: true },
			Object.keys(files)
		)) {
			chunks.push(chunk as Buffer);
		}
		return Buffer.concat(chunks);
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
}

export function integrityOf(bytes: Buffer): string {
	return `sha512-${createHash('sha512').update(bytes).digest('base64')}`;
}

/**
 * A registry serving rocksdb-js 2.16.1, its Linux x64 glibc prebuild, and a synthetic benchmark CLI
 * tarball whose `package/dist/manifest.json` is `suiteManifest()`.
 */
export async function startNpmMock(): Promise<NpmMock> {
	const versions = new Map<string, RegistryVersionDocument>();
	const tarballs = new Map<string, Buffer>();
	const calls: string[] = [];
	const state = { versions, tarballs, calls, barrier: undefined as Barrier | undefined };
	const server = await serve((request, _body, url) => {
		const path = decodeURIComponent(url.pathname);
		calls.push(`${request.method} ${path}`);
		const tarball = tarballs.get(path);
		if (tarball) {
			return { status: 200, raw: tarball };
		}
		const match = /^\/(@[^/]+\/[^/]+)\/([^/]+)$/.exec(path);
		const document = match && versions.get(`${match[1]}@${match[2]}`);
		const response = document
			? { status: 200, body: document }
			: { status: 404, body: { error: 'Not found' } };
		return state.barrier ? state.barrier.wait(response) : response;
	});
	const prebuild = '@harperfast/rocksdb-js-linux-x64-glibc';
	versions.set(`@harperfast/rocksdb-js@${RELEASE_VERSION}`, {
		name: '@harperfast/rocksdb-js',
		version: RELEASE_VERSION,
		dist: {
			integrity: INTEGRITY.root,
			tarball: `${server.url}@harperfast/rocksdb-js/-/rocksdb-js-${RELEASE_VERSION}.tgz`,
		},
		optionalDependencies: {
			[prebuild]: RELEASE_VERSION,
			'@harperfast/rocksdb-js-darwin-arm64': RELEASE_VERSION,
		},
	});
	versions.set(`${prebuild}@${RELEASE_VERSION}`, {
		name: prebuild,
		version: RELEASE_VERSION,
		dist: { integrity: INTEGRITY.prebuild, tarball: `${server.url}${prebuild}/-/x.tgz` },
		os: ['linux'],
		cpu: ['x64'],
		libc: ['glibc'],
	});
	await publishSuite({ versions, tarballs, url: server.url }, SUITE_VERSION, suiteManifest());
	return Object.assign(state, server);
}

export async function publishSuite(
	registry: Pick<NpmMock, 'versions' | 'tarballs' | 'url'>,
	version: string,
	manifest: unknown
): Promise<Buffer> {
	const archive = await packTarball({
		'package/package.json': JSON.stringify({ name: '@harperfast/rocksdb-js-bench', version }),
		'package/dist/manifest.json': JSON.stringify(manifest),
	});
	const path = `/@harperfast/rocksdb-js-bench/-/rocksdb-js-bench-${version}.tgz`;
	registry.tarballs.set(path, archive);
	registry.versions.set(`@harperfast/rocksdb-js-bench@${version}`, {
		name: '@harperfast/rocksdb-js-bench',
		version,
		dist: { integrity: integrityOf(archive), tarball: new URL(path.slice(1), registry.url).href },
	});
	return archive;
}
