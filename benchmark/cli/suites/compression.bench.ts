import { benchmark, describe } from '../src/harness/index.ts';

/**
 * Write/read throughput of each compression algorithm. The algorithm list is static so benchmark
 * ids match across releases; builds without an algorithm skip it.
 *
 * Pair the timings here with the on-disk size assertions in
 * `test/compression.test.ts` to reason about the space/speed tradeoff.
 */

const RECORD_COUNT = 5000;
const ALGORITHMS = ['none', 'snappy', 'zlib', 'bzip2', 'lz4', 'lz4hc', 'xpress', 'zstd'] as const;

type Record = { key: number; value: unknown };

// Compressible, realistic-ish JSON records: repetitive text compresses well,
// which is what makes the algorithm differences observable. Values exceed
// `minBlobSize` so blob-file compression is exercised alongside SST block
// compression; 2048 matches the fixed threshold of older releases being compared.
function makeRecords(count: number): Record[] {
	const filler = 'the quick brown fox jumps over the lazy dog '.repeat(48);
	const records: Record[] = [];
	for (let i = 0; i < count; i++) {
		records.push({
			key: i,
			value: {
				id: i,
				name: `record-${i}`,
				note: filler,
				tags: ['alpha', 'beta', 'gamma', 'delta'],
			},
		});
	}
	return records;
}

describe(`compression - write ${RECORD_COUNT} compressible records`, () => {
	for (const algorithm of ALGORITHMS) {
		benchmark({
			name: algorithm,
			requires: ['compression'],
			skipIf: (target) =>
				target.supportedCompression?.includes(algorithm) ? undefined : 'unsupported-by-build',
			dbOptions: { compression: algorithm, minBlobSize: 2048 },
			setup(ctx) {
				ctx.records = makeRecords(RECORD_COUNT);
			},
			bench({ db, records }) {
				for (const r of records as Record[]) {
					db.putSync(r.key, r.value);
				}
				db.flushSync();
			},
		});
	}
});

describe(`compression - read ${RECORD_COUNT} compressible records`, () => {
	for (const algorithm of ALGORITHMS) {
		benchmark({
			name: algorithm,
			requires: ['compression'],
			skipIf: (target) =>
				target.supportedCompression?.includes(algorithm) ? undefined : 'unsupported-by-build',
			dbOptions: { compression: algorithm, minBlobSize: 2048 },
			setup(ctx) {
				const records = makeRecords(RECORD_COUNT);
				for (const r of records) {
					ctx.db.putSync(r.key, r.value);
				}
				ctx.db.flushSync();
				ctx.db.compactSync();
				ctx.keys = records.map((r) => r.key);
			},
			bench({ db, keys }) {
				for (const k of keys as number[]) {
					db.getSync(k);
				}
			},
		});
	}
});
