import { ApiError, UpstreamError } from '../../lib/errors.ts';
import { createNpmClient, fetchSuiteManifest, verifyRelease } from '../../lib/npm.ts';
import { prebuildName } from '../../shared/rules.ts';
import { resultDocument, SUITE_VERSION, suiteManifest } from '../fixtures.ts';
import { integrityOf, type NpmMock, packTarball, publishSuite, startNpmMock } from '../mocks.ts';
import assert from 'node:assert';
import { after, before, describe, test } from 'node:test';

function refusedWith(code: string) {
	return (error: unknown) =>
		error instanceof ApiError && error.statusCode === 422 && error.code === code;
}

describe('npm verification', () => {
	let npm: NpmMock;
	const client = () => createNpmClient(new URL(npm.url));

	before(async () => {
		npm = await startNpmMock();
	});

	after(() => npm.close());

	describe('verifyRelease', () => {
		test('accepts the published release and prebuild', async () => {
			await verifyRelease(client(), resultDocument());
		});

		test('refuses an unpublished release', async () => {
			const document = resultDocument();
			document.rocksdbJs.version = '2.99.0';
			await assert.rejects(verifyRelease(client(), document), refusedWith('release-unpublished'));
		});

		test('refuses a root integrity the registry does not list', async () => {
			const document = resultDocument();
			document.rocksdbJs.integrity = `sha512-${Buffer.from('other').toString('base64')}`;
			await assert.rejects(verifyRelease(client(), document), refusedWith('integrity-mismatch'));
		});

		test('refuses a prebuild integrity the registry does not list', async () => {
			const document = resultDocument();
			document.rocksdbJs.prebuild.integrity = `sha512-${Buffer.from('other').toString('base64')}`;
			await assert.rejects(verifyRelease(client(), document), refusedWith('integrity-mismatch'));
		});

		test('refuses a prebuild other than the one the machine loads', async () => {
			const document = resultDocument();
			document.machine.arch = 'arm64';
			await assert.rejects(verifyRelease(client(), document), refusedWith('prebuild-mismatch'));
		});

		test('refuses a prebuild the release does not list, or at another version', async () => {
			const unlisted = resultDocument();
			unlisted.machine.os = 'darwin';
			unlisted.machine.libc = null;
			unlisted.rocksdbJs.prebuild.name = prebuildName(unlisted.machine);
			await assert.rejects(verifyRelease(client(), unlisted), refusedWith('prebuild-mismatch'));
			const otherVersion = resultDocument();
			otherVersion.rocksdbJs.prebuild.version = '2.16.0';
			await assert.rejects(verifyRelease(client(), otherVersion), refusedWith('prebuild-mismatch'));
		});

		test('maps an undetected Linux libc to glibc, as the CLI does', async () => {
			const document = resultDocument();
			document.machine.libc = null;
			await verifyRelease(client(), document);
		});

		test('refuses a prebuild whose declared platform differs from the machine', async () => {
			const key = '@harperfast/rocksdb-js-linux-x64-glibc@2.16.1';
			const published = npm.versions.get(key)!;
			npm.versions.set(key, { ...published, libc: ['musl'] });
			try {
				await assert.rejects(
					verifyRelease(client(), resultDocument()),
					refusedWith('prebuild-mismatch')
				);
			} finally {
				npm.versions.set(key, published);
			}
		});

		test('fails closed when the registry fails', async () => {
			const failing = createNpmClient(
				new URL(npm.url),
				async () => new Response('{}', { status: 500 })
			);
			await assert.rejects(verifyRelease(failing, resultDocument()), UpstreamError);
		});
	});

	describe('fetchSuiteManifest', () => {
		test('reads the manifest from the verified tarball', async () => {
			const fetched = await fetchSuiteManifest(client(), SUITE_VERSION);
			assert.deepStrictEqual(fetched.manifest, suiteManifest());
			assert.match(fetched.integrity, /^sha512-/);
		});

		test('refuses an unpublished suite version', async () => {
			await assert.rejects(fetchSuiteManifest(client(), '0.9.0'), refusedWith('suite-unpublished'));
		});

		test('refuses a tarball that does not match its integrity', async () => {
			const archive = await publishSuite(npm, '0.2.0', suiteManifest('0.2.0'));
			const path = '/@harperfast/rocksdb-js-bench/-/rocksdb-js-bench-0.2.0.tgz';
			npm.tarballs.set(path, Buffer.concat([archive, Buffer.from([0])]));
			await assert.rejects(fetchSuiteManifest(client(), '0.2.0'), /does not match its integrity/);
		});

		test('refuses a tarball served from another origin', async () => {
			await publishSuite(npm, '0.3.0', suiteManifest('0.3.0'));
			const key = '@harperfast/rocksdb-js-bench@0.3.0';
			const published = npm.versions.get(key)!;
			npm.versions.set(key, {
				...published,
				dist: { ...published.dist, tarball: 'http://127.0.0.2:1/x.tgz' },
			});
			await assert.rejects(fetchSuiteManifest(client(), '0.3.0'), /another origin/);
		});

		test('refuses a package without a manifest', async () => {
			const archive = await packTarball({ 'package/package.json': '{}' });
			const path = '/@harperfast/rocksdb-js-bench/-/rocksdb-js-bench-0.4.0.tgz';
			await publishSuite(npm, '0.4.0', {});
			npm.tarballs.set(path, archive);
			const key = '@harperfast/rocksdb-js-bench@0.4.0';
			const published = npm.versions.get(key)!;
			npm.versions.set(key, {
				...published,
				dist: { ...published.dist, integrity: integrityOf(archive) },
			});
			await assert.rejects(fetchSuiteManifest(client(), '0.4.0'), refusedWith('suite-invalid'));
		});
	});
});
