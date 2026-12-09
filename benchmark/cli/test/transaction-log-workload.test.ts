import { dbRunner } from '../../../test/lib/util.ts';
import type { BenchmarkContext, BenchmarkDefinition } from '../src/harness/registry.ts';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';

vi.mock('../src/harness/data.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../src/harness/data.ts')>()),
	random: vi.fn(),
}));

describe('one-entry transaction-log workload', () => {
	let definition: BenchmarkDefinition;
	beforeAll(async () => {
		vi.stubEnv('ROCKSDB_JS_BENCH_COLLECT', '1');
		await import('../suites/transaction-log.bench.ts');
		const { registeredBenchmarks } = await import('../src/harness/registry.ts');
		definition = registeredBenchmarks().find((entry) =>
			entry.id.includes('read one entry from random position')
		)!.definition;
	});
	afterAll(() => vi.unstubAllEnvs());

	it('commits fixed timestamps and reads both ends of the sampled range', async () => {
		await dbRunner(async ({ db }) => {
			const ctx: BenchmarkContext = { db };
			await definition.setup!(ctx);
			const timestamps = Array.from(ctx.log.query({ start: 0 }), (entry: any) => entry.timestamp);
			expect(timestamps).toEqual(Array.from({ length: 1000 }, (_, i) => 10_000 + i));
			const { random } = await import('../src/harness/data.ts');
			for (const draw of [0, 0.5, 0.999999]) {
				vi.mocked(random).mockReturnValue(draw);
				await expect(definition.bench(ctx)).resolves.toBeUndefined();
			}
		});
	});

	it('fails instead of counting an empty query as a successful read', async () => {
		const { random } = await import('../src/harness/data.ts');
		vi.mocked(random).mockReturnValue(0.999999);
		await expect(
			definition.bench({ db: {}, start: 10_000, log: { query: () => [] } })
		).rejects.toThrow(/returned no entry/);
	});
});
