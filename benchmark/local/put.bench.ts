import { generateTestData, describe } from '../cli/src/harness/index.ts';
import { lmdbBenchmark as benchmark } from './lmdb.ts';

describe('put', () => {
	const SMALL_DATASET = 100;
	// Generated per benchmark, after the harness seeds it from the benchmark id.
	const smallDataset = () => generateTestData(SMALL_DATASET, 20, 100);

	describe('small dataset (100 records)', () => {
		benchmark({
			setup(ctx) {
				ctx.data = smallDataset();
			},
			async bench({ data, db }) {
				for (const item of data) {
					await db.put(item.key, item.value);
				}
			},
		});
	});
});
