import { readTarEntry, TarballError } from '../../lib/tarball.ts';
import { packTarball } from '../mocks.ts';
import assert from 'node:assert';
import { randomBytes } from 'node:crypto';
import { describe, test } from 'node:test';
import { gunzipSync, gzipSync } from 'node:zlib';
import { Parser } from 'tar';

/** Bytes `work` passes to the tar parser. */
async function parsedBytes(work: () => Promise<unknown>): Promise<number> {
	const write = Parser.prototype.write;
	let bytes = 0;
	Parser.prototype.write = function (this: Parser, chunk: unknown, ...rest: unknown[]) {
		bytes += Buffer.isBuffer(chunk) ? chunk.length : 0;
		return (write as (...args: unknown[]) => boolean).call(this, chunk, ...rest);
	} as typeof write;
	try {
		await work().catch(() => {});
	} finally {
		Parser.prototype.write = write;
	}
	return bytes;
}

const limits = { maxEntries: 10, maxTotalBytes: 1024 * 1024, maxEntryBytes: 1024 };
const MANIFEST = 'package/dist/manifest.json';

describe('readTarEntry', () => {
	test('reads one file from a gzipped archive', async () => {
		const archive = await packTarball({ 'package/package.json': '{}', [MANIFEST]: '{"a":1}' });
		assert.strictEqual(String(await readTarEntry(archive, MANIFEST, limits)), '{"a":1}');
		assert.strictEqual(await readTarEntry(archive, 'package/other.json', limits), undefined);
	});

	test('resolves PAX long paths', async () => {
		const long = `package/${'d'.repeat(120)}/${'f'.repeat(80)}.json`;
		const archive = await packTarball({ [long]: 'long' });
		assert.strictEqual(String(await readTarEntry(archive, long, limits)), 'long');
	});

	test('refuses archives past the entry, total and entry size caps', async () => {
		const archive = await packTarball({
			'package/a': 'a',
			'package/b': 'b',
			[MANIFEST]: 'x'.repeat(2000),
		});
		const refused = (error: unknown) => error instanceof TarballError;
		await assert.rejects(readTarEntry(archive, MANIFEST, { ...limits, maxEntries: 2 }), refused);
		await assert.rejects(
			readTarEntry(archive, MANIFEST, { ...limits, maxTotalBytes: 1000 }),
			refused
		);
		await assert.rejects(readTarEntry(archive, MANIFEST, limits), refused);
	});

	test('refuses a corrupt archive', async () => {
		await assert.rejects(
			readTarEntry(Buffer.from('not a tarball'.repeat(100)), MANIFEST, limits),
			TarballError
		);
	});

	test('reads an archive spanning many writes', async () => {
		const files: Record<string, string> = {};
		for (let i = 0; i < 20; i++) {
			files[`package/random-${i}`] = randomBytes(16 * 1024).toString('base64');
		}
		files[MANIFEST] = '{"a":1}';
		const archive = await packTarball(files);
		assert.ok(archive.length > 256 * 1024);
		assert.strictEqual(
			String(await readTarEntry(archive, MANIFEST, { ...limits, maxEntries: 100 })),
			'{"a":1}'
		);
	});

	test('stops inflating once a cap trips', async () => {
		const archive = await packTarball({
			'package/a': 'x'.repeat(1024 * 1024),
			'package/b': randomBytes(256 * 1024).toString('base64'),
		});
		const bytes = await parsedBytes(() => readTarEntry(archive, MANIFEST, limits));
		assert.ok(bytes > 0 && bytes < archive.length / 4, `${bytes} of ${archive.length} bytes`);
	});

	test('refuses a truncated archive, compressed or not', async () => {
		const archive = await packTarball({
			'package/a': randomBytes(8 * 1024).toString('base64'),
			[MANIFEST]: '{"a":1}',
		});
		const tar = gunzipSync(archive);
		for (const truncated of [
			archive.subarray(0, archive.length - 10),
			gzipSync(tar.subarray(0, 512 + 100)),
			gzipSync(tar.subarray(0, tar.length - 1024 - 1)),
			tar.subarray(0, 512 + 100),
		]) {
			await assert.rejects(readTarEntry(truncated, MANIFEST, limits), TarballError);
		}
	});
});
