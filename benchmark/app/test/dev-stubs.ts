/**
 * Local stand-ins for GitHub and npm, for running the site by hand before the GitHub App exists and
 * before the CLI is published. GitHub is the test mock, with one HarperFast member and one device-flow
 * token. npm serves the packed CLI as `@harperfast/rocksdb-js-bench` and forwards every other request
 * to registry.npmjs.org, so the real releases the CLI benchmarks verify against their real integrity.
 *
 *   node test/dev-stubs.ts --tarball <packed CLI .tgz> [--id <github id>] [--login <login>] [--out <dir>]
 *
 * It writes `<out>/env.sh` (default `.dev`), which exports the site's settings, and
 * `<out>/github-tokens`, single-use device-flow tokens for the member, and keeps running until
 * interrupted.
 */
import { GITHUB_APP, integrityOf, startGithubMock } from './mocks.ts';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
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

const github = await startGithubMock();
github.accounts.set(githubId, { id: githubId, login: values.login, membership: 'active' });
// Each device-flow token is single-use, so a session needs several: one per `setup`.
const githubTokens = Array.from(
	{ length: 20 },
	(_, index) => `ghu_dev${String(index).padStart(30, '0')}`
);
for (const token of githubTokens) {
	github.userTokens.set(token, { accountId: githubId, clientId: GITHUB_APP.clientId });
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
	const upstream = await fetch(`${UPSTREAM}${url.pathname}${url.search}`, {
		headers: { accept: request.headers.accept ?? 'application/json' },
		redirect: 'manual',
	});
	response.writeHead(upstream.status, {
		'content-type': upstream.headers.get('content-type') ?? 'application/octet-stream',
	});
	response.end(Buffer.from(await upstream.arrayBuffer()));
});
await new Promise<void>((ready) => npm.listen(0, '127.0.0.1', ready));
const npmUrl = `http://127.0.0.1:${(npm.address() as AddressInfo).port}/`;

const quote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;
const settings: Record<string, string> = {
	GITHUB_APP_CLIENT_ID: GITHUB_APP.clientId,
	GITHUB_APP_CLIENT_SECRET: GITHUB_APP.clientSecret,
	GITHUB_APP_INSTALLATION_ID: GITHUB_APP.installationId,
	GITHUB_APP_PRIVATE_KEY: github.privateKey,
	BENCH_GITHUB_API_URL: github.url,
	BENCH_NPM_REGISTRY_URL: npmUrl,
	BENCH_SUBMISSIONS: 'on',
	BENCH_OWNERS: String(githubId),
};
const out = resolve(values.out);
mkdirSync(out, { recursive: true });
writeFileSync(
	resolve(out, 'env.sh'),
	Object.entries(settings)
		.map(([name, value]) => `export ${name}=${quote(value)}`)
		.join('\n') + '\n',
	{ mode: 0o600 }
);
writeFileSync(resolve(out, 'github-tokens'), `${githubTokens.join('\n')}\n`, { mode: 0o600 });
console.log(`GitHub stand-in: ${github.url} (member ${values.login}, id ${githubId})`);
console.log(
	`npm stand-in:    ${npmUrl} (serving ${SUITE}@${suiteVersion}; everything else from npm)`
);
console.log(`Settings:        source ${resolve(out, 'env.sh')}`);
console.log(`GitHub tokens:   ${resolve(out, 'github-tokens')} (one per setup; each works once)`);
console.log('Ctrl-C to stop.');

process.on('SIGINT', async () => {
	npm.close();
	await github.close();
	process.exit(0);
});
