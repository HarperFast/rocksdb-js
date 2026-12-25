import { readTarEntry, TarballError } from '../../lib/tarball.ts';
import { packTarball } from '../mocks.ts';
import assert from 'node:assert';
import { randomBytes } from 'node:crypto';
import { describe, test } from 'node:test';
import { createGunzip, gunzipSync, gzipSync } from 'node:zlib';
import { Header } from 'tar';

/** Compressed bytes `work` passes to gunzip. */
async function inflatedFrom(work: () => Promise<unknown>): Promise<number> {
	const prototype = Object.getPrototypeOf(createGunzip()) as {
		write: (...args: unknown[]) => boolean;
	};
	const write = prototype.write;
	let bytes = 0;
	prototype.write = function (this: unknown, chunk: unknown, ...rest: unknown[]) {
		bytes += Buffer.isBuffer(chunk) ? chunk.length : 0;
		return write.call(this, chunk, ...rest);
	};
	try {
		await work().catch(() => {});
	} finally {
		prototype.write = write;
	}
	return bytes;
}

function tarBlock(path: string, type: 'File' | 'ExtendedHeader', size: number): Buffer {
	const block = Buffer.alloc(512);
	new Header({ path, type, size, mode: 0o644, uid: 0, gid: 0, mtime: new Date(0) }).encode(block);
	return block;
}

function padded(data: Buffer): Buffer {
	return Buffer.concat([data, Buffer.alloc((512 - (data.length % 512)) % 512)]);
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
		const long = `package/${'f'.repeat(150)}.json`;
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
		const bytes = await inflatedFrom(() => readTarEntry(archive, MANIFEST, limits));
		assert.ok(bytes > 0 && bytes < archive.length / 4, `${bytes} of ${archive.length} bytes`);
	});

	test('counts PAX metadata and padding against the total cap', async () => {
		const manifest = Buffer.from('{"a":1}');
		const pax = Buffer.alloc(2 * 1024 * 1024);
		const archive = gzipSync(
			Buffer.concat([
				tarBlock('PaxHeader/comment', 'ExtendedHeader', pax.length),
				pax,
				tarBlock(MANIFEST, 'File', manifest.length),
				padded(manifest),
				Buffer.alloc(1024),
			])
		);
		assert.strictEqual(
			String(await readTarEntry(archive, MANIFEST, { ...limits, maxTotalBytes: 4 * 1024 * 1024 })),
			'{"a":1}'
		);
		await assert.rejects(readTarEntry(archive, MANIFEST, limits), /expands past/);
	});

	test('refuses an archive compressed twice', async () => {
		const archive = await packTarball({ [MANIFEST]: '{"a":1}' });
		await assert.rejects(
			readTarEntry(gzipSync(archive), MANIFEST, limits),
			/compressed more than once/
		);
	});

	test('refuses an archive compressed twice whose first inflated chunk is one byte', async () => {
		const inner = await packTarball({ [MANIFEST]: '{"a":1}' });
		const head = gzipSync(inner.subarray(0, 1));
		// FEXTRA pads the first member to end exactly where the first write to gunzip does.
		const extra = 16 * 1024 - head.length - 2;
		const first = Buffer.concat([
			head.subarray(0, 3),
			Buffer.from([head[3] | 0x04]),
			head.subarray(4, 10),
			Buffer.from([extra & 0xff, extra >> 8]),
			Buffer.alloc(extra),
			head.subarray(10),
		]);
		assert.strictEqual(first.length, 16 * 1024);
		const archive = Buffer.concat([first, gzipSync(inner.subarray(1))]);
		assert.deepStrictEqual(gunzipSync(archive), inner);
		await assert.rejects(readTarEntry(archive, MANIFEST, limits), /compressed more than once/);
	});

	test('counts PAX and GNU metadata records against the entry cap', async () => {
		// A name past ustar's 100 bytes that no prefix split can hold needs a PAX record.
		const long = `package/${'f'.repeat(150)}.json`;
		const archive = await packTarball({ [long]: 'long' });
		await assert.rejects(
			readTarEntry(archive, long, { ...limits, maxEntries: 1 }),
			/more than 1 entries/
		);
		assert.strictEqual(
			String(await readTarEntry(archive, long, { ...limits, maxEntries: 2 })),
			'long'
		);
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
