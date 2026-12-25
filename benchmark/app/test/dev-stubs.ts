/**
 * Local stand-ins for GitHub and npm, for running the site by hand before the CLI is published. npm
 * serves the packed CLI as `@harperfast/rocksdb-js-bench` and forwards every other request to
 * registry.npmjs.org, so the real releases the CLI benchmarks verify against their real integrity.
 * GitHub is the test mock, with one HarperFast member and single-use device-flow tokens; with
 * `--npm-only` there is no mock, for signing in through a real GitHub App. `--npm-port` fixes the npm
 * stand-in's port (default: any free one), so restarting it doesn't change the site's settings.
 *
 *   node test/dev-stubs.ts --tarball <packed CLI .tgz> [--npm-only] [--npm-port <port>] [--id <github id>] [--login <login>] [--out <dir>]
 *
 * It writes `<out>/env.sh` (default `.dev`), which exports the site's settings, and, without
 * `--npm-only`, `<out>/github-tokens`, the member's tokens. It keeps running until interrupted.
 */
import { GITHUB_APP, integrityOf, startGithubMock } from './mocks.ts';
import { randomBytes } from 'node:crypto';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { gunzipSync } from 'node:zlib';

const UPSTREAM = 'https://registry.npmjs.org';
const SUITE = '@harperfast/rocksdb-js-bench';

const { values } = parseArgs({
	options: {
		tarball: { type: 'string' },
		'npm-only': { type: 'boolean', default: false },
		'npm-port': { type: 'string', default: '0' },
		id: { type: 'string', default: '1' },
		login: { type: 'string', default: 'dev-member' },
		out: { type: 'string', default: '.dev' },
	},
});
if (!values.tarball) {
	throw new Error('--tarball <packed CLI .tgz> is required');
}
const tarball = readFileSync(values.tarball);
const suiteVersion = readPackageVersion(tarball);
const githubId = Number(values.id);

function readPackageVersion(archive: Buffer): string {
	const tar = gunzipSync(archive);
	for (let offset = 0; offset + 512 <= tar.length;) {
		const name = tar
			.subarray(offset, offset + 100)
			.toString('utf8')
			.replace(/\0.*$/s, '');
		const size =
			parseInt(
				tar
					.subarray(offset + 124, offset + 136)
					.toString('utf8')
					.trim(),
				8
			) || 0;
		if (name === 'package/package.json') {
			return JSON.parse(tar.subarray(offset + 512, offset + 512 + size).toString('utf8')).version;
		}
		if (!name) {
			break;
		}
		offset += 512 + Math.ceil(size / 512) * 512;
	}
	throw new Error(`${values.tarball} has no package/package.json`);
}

const github = values['npm-only'] ? undefined : await startGithubMock();
// Each device-flow token is single-use, so a session needs several: one per `setup`.
// Random per start: the site's local root remembers exchanged tokens across stub restarts.
const githubTokens = Array.from({ length: 20 }, () => `ghu_dev${randomBytes(15).toString('hex')}`);
if (github) {
	github.accounts.set(githubId, { id: githubId, login: values.login, membership: 'active' });
	for (const token of githubTokens) {
		github.userTokens.set(token, { accountId: githubId, clientId: GITHUB_APP.clientId });
	}
}

const npm = createServer(async (request, response) => {
	const url = new URL(request.url ?? '/', 'http://localhost');
	const path = decodeURIComponent(url.pathname);
	const tarballPath = `/${SUITE}/-/rocksdb-js-bench-${suiteVersion}.tgz`;
	if (path === `/${SUITE}/${suiteVersion}`) {
		response.writeHead(200, { 'content-type': 'application/json' });
		response.end(
			JSON.stringify({
				name: SUITE,
				version: suiteVersion,
				dist: { integrity: integrityOf(tarball), tarball: new URL(tarballPath, npmUrl).href },
			})
		);
		return;
	}
	if (path === tarballPath) {
		response.writeHead(200, { 'content-type': 'application/octet-stream' });
		response.end(tarball);
		return;
	}
	if (path.startsWith(`/${SUITE}/`)) {
		response.writeHead(404, { 'content-type': 'application/json' });
		response.end('{}');
		return;
	}
	const abandoned = new AbortController();
	response.once('close', () => {
		if (!response.writableFinished) {
			abandoned.abort();
		}
	});
	let upstream: Response;
	let body: Buffer;
	try {
		upstream = await fetch(`${UPSTREAM}${url.pathname}${url.search}`, {
			headers: { accept: request.headers.accept ?? 'application/json' },
			redirect: 'manual',
			signal: AbortSignal.any([abandoned.signal, AbortSignal.timeout(30_000)]),
		});
		body = Buffer.from(await upstream.arrayBuffer());
	} catch (error) {
		if (abandoned.signal.aborted) {
			return;
		}
		response.writeHead(502, { 'content-type': 'text/plain' });
		response.end(`npm could not be reached: ${(error as Error).message}`);
		return;
	}
	if (abandoned.signal.aborted) {
		return;
	}
	response.writeHead(upstream.status, {
		'content-type': upstream.headers.get('content-type') ?? 'application/octet-stream',
	});
	response.end(body);
});
await new Promise<void>((ready) => npm.listen(Number(values['npm-port']), '127.0.0.1', ready));
const npmUrl = `http://127.0.0.1:${(npm.address() as AddressInfo).port}/`;

const quote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;
const settings: Record<string, string> = {
	...(github && {
		GITHUB_APP_CLIENT_ID: GITHUB_APP.clientId,
		GITHUB_APP_SLUG: GITHUB_APP.slug,
		GITHUB_APP_CLIENT_SECRET: GITHUB_APP.clientSecret,
		GITHUB_APP_INSTALLATION_ID: GITHUB_APP.installationId,
		GITHUB_APP_PRIVATE_KEY: github.privateKey,
		BENCH_GITHUB_API_URL: github.url,
		BENCH_OWNERS: String(githubId),
	}),
	BENCH_NPM_REGISTRY_URL: npmUrl,
	BENCH_SUBMISSIONS: 'on',
};
const out = resolve(values.out);
mkdirSync(out, { recursive: true });
writeFileSync(
	resolve(out, 'env.sh'),
	[
		// A shell that sourced a mock run's file would otherwise keep the mock's GitHub settings; the
		// real App's settings are sourced after this file.
		...(github
			? []
			: [
					'unset BENCH_GITHUB_API_URL BENCH_OWNERS GITHUB_APP_CLIENT_ID GITHUB_APP_SLUG GITHUB_APP_CLIENT_SECRET GITHUB_APP_INSTALLATION_ID GITHUB_APP_PRIVATE_KEY',
				]),
		...Object.entries(settings).map(([name, value]) => `export ${name}=${quote(value)}`),
	].join('\n') + '\n',
	{ mode: 0o600 }
);
if (github) {
	writeFileSync(resolve(out, 'github-tokens'), `${githubTokens.join('\n')}\n`, { mode: 0o600 });
	console.log(`GitHub stand-in: ${github.url} (member ${values.login}, id ${githubId})`);
} else {
	rmSync(resolve(out, 'github-tokens'), { force: true });
}
console.log(
	`npm stand-in:    ${npmUrl} (serving ${SUITE}@${suiteVersion}; everything else from npm)`
);
console.log(`Settings:        source ${resolve(out, 'env.sh')}`);
if (github) {
	console.log(`GitHub tokens:   ${resolve(out, 'github-tokens')} (one per setup; each works once)`);
}
console.log('Ctrl-C to stop.');

process.on('SIGINT', async () => {
	npm.close();
	await github?.close();
	process.exit(0);
});
