import { readTarEntry, TarballError } from '../../lib/tarball.ts';
import { packTarball } from '../mocks.ts';
import assert from 'node:assert';
import { describe, test } from 'node:test';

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
});
