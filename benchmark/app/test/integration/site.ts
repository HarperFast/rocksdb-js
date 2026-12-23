import { GITHUB_APP, type GithubMock, type NpmMock } from '../mocks.ts';
import {
	type ContextWithHarper,
	setupHarperWithFixture,
	startHarper,
	killHarper,
} from '@harperfast/integration-testing';
import { cp, mkdir, mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';

const APP_DIR = join(import.meta.dirname, '..', '..');
const SOURCES = [
	'config.yaml',
	'roles.yaml',
	'schema.graphql',
	'package.json',
	'lib',
	'resources',
	'server',
	'shared',
	'web',
];
export const MAX_BODY_BYTES = 4 * 1024 * 1024;

/**
 * Copies the app's sources and its production dependencies (what `npm install --omit=dev` would
 * install) into a fresh component directory, since Harper copies the fixture and follows symlinks.
 */
async function buildComponent(root: string): Promise<string> {
	const dir = join(root, 'rocksdb-js-bench');
	await mkdir(dir);
	for (const source of SOURCES) {
		await cp(join(APP_DIR, source), join(dir, source), { recursive: true });
	}
	const lock = JSON.parse(await readFile(join(APP_DIR, 'package-lock.json'), 'utf8'));
	for (const [path, entry] of Object.entries<{ dev?: boolean }>(lock.packages)) {
		if (/^node_modules\/(@[^/]+\/)?[^/]+$/.test(path) && !entry.dev) {
			await cp(join(APP_DIR, path), join(dir, path), { recursive: true });
		}
	}
	return dir;
}

export interface SiteOptions {
	github: GithubMock;
	npm: NpmMock;
	submissions: 'off' | 'owners' | 'on';
	owners: number[];
}

function siteEnv(options: SiteOptions): Record<string, string> {
	return {
		AUTHENTICATION_AUTHORIZELOCAL: 'false',
		BENCH_TEST_CRITICAL_SECTION_DELAY_MS: '25',
		BENCH_SUBMISSIONS: options.submissions,
		BENCH_OWNERS: options.owners.join(','),
		BENCH_GITHUB_API_URL: options.github.url,
		BENCH_NPM_REGISTRY_URL: options.npm.url,
		GITHUB_APP_CLIENT_ID: GITHUB_APP.clientId,
		GITHUB_APP_SLUG: GITHUB_APP.slug,
		GITHUB_APP_CLIENT_SECRET: GITHUB_APP.clientSecret,
		GITHUB_APP_PRIVATE_KEY: options.github.privateKey,
		GITHUB_APP_INSTALLATION_ID: GITHUB_APP.installationId,
	};
}

// Several worker threads, so the quota, claim and token-cap locks are exercised across threads
// (the framework's default is one).
const CONFIG = {
	authentication: { authorizeLocal: false },
	http: { maxRequestBodySize: MAX_BODY_BYTES },
	threads: { count: 4 },
};

async function waitForSite(ctx: ContextWithHarper): Promise<void> {
	const deadline = Date.now() + 60_000;
	for (;;) {
		try {
			const response = await fetch(new URL('/api/v1/auth/github', ctx.harper.httpURL));
			if (response.status === 200) {
				return;
			}
		} catch {}
		if (Date.now() > deadline) {
			throw new Error('The app did not start serving within 60 s');
		}
		await sleep(250);
	}
}

export async function startSite(ctx: ContextWithHarper, options: SiteOptions): Promise<void> {
	const root = await mkdtemp(join(tmpdir(), 'bench-app-'));
	try {
		await setupHarperWithFixture(ctx, await buildComponent(root), {
			config: CONFIG,
			env: siteEnv(options),
		});
	} finally {
		await rm(root, { recursive: true, force: true });
	}
	await waitForSite(ctx);
}

/** Restarts the same install with other settings; the data survives. */
export async function restartSite(ctx: ContextWithHarper, options: SiteOptions): Promise<void> {
	await killHarper(ctx);
	await startHarper(ctx, { config: CONFIG, env: siteEnv(options) });
	await waitForSite(ctx);
}
