import { generateTestData, random, seedRandom } from '../src/harness/data.ts';
import { concurrent } from '../src/harness/index.ts';
import { benchmarkId, register, registeredBenchmarks } from '../src/harness/registry.ts';
import { rocksdbStore } from '../src/harness/target.ts';
import { describe, expect, it } from 'vitest';

describe('seeded data', () => {
	it('repeats for the same seed and differs for another', () => {
		seedRandom('suite > bench');
		const first = generateTestData(5);
		seedRandom('suite > bench');
		expect(generateTestData(5)).toEqual(first);
		seedRandom('suite > other');
		expect(generateTestData(5)).not.toEqual(first);
	});

	it('stays in [0, 1)', () => {
		seedRandom(42);
		for (let i = 0; i < 10_000; i++) {
			const value = random();
			expect(value >= 0 && value < 1).toBe(true);
		}
	});
});

describe('registry', () => {
	it('builds ids from the describe path and refuses duplicates', () => {
		expect(benchmarkId(['get()', 'random keys'], 'rocksdb')).toBe('get() > random keys > rocksdb');
		const path = ['harness.test', String(Math.random())];
		const entry = register({ bench() {} }, rocksdbStore, 'single', path);
		expect(entry).toMatchObject({ name: 'rocksdb', mode: 'full', requires: [], kind: 'single' });
		expect(registeredBenchmarks()).toContain(entry);
		expect(() => register({ bench() {} }, rocksdbStore, 'single', path)).toThrow(/Duplicate/);
	});

	it('refuses a worker count that is not a positive integer', () => {
		for (const numWorkers of [0, -1, 1.5, Number.NaN]) {
			expect(() =>
				register(
					{ name: `workers ${numWorkers}`, numWorkers, bench() {} },
					rocksdbStore,
					'worker',
					['registry']
				)
			).toThrow(/positive integer/);
		}
	});
});

describe('concurrent', () => {
	it('lets invocations overlap and reports a failure only after every one has settled', async () => {
		let running = 0;
		let peak = 0;
		let settled = 0;
		let call = 0;
		const definition = concurrent({
			concurrencyMaximum: 4,
			restEachTurn: false,
			async bench() {
				const mine = call++;
				running++;
				peak = Math.max(peak, running);
				await new Promise((resolve) => setTimeout(resolve, 5));
				running--;
				settled++;
				if (mine === 3) {
					throw new Error('last call failed');
				}
			},
		});
		const ctx = { db: {} };
		for (let i = 0; i < 3; i++) {
			await definition.bench(ctx);
		}
		if (process.platform === 'win32') {
			// Windows runs one invocation at a time, so the failure surfaces from the call itself.
			await expect(definition.bench(ctx)).rejects.toThrow('last call failed');
			await expect(definition.teardown!(ctx)).rejects.toThrow('last call failed');
		} else {
			await definition.bench(ctx);
			await expect(definition.teardown!(ctx)).rejects.toThrow('last call failed');
			expect(peak).toBeGreaterThan(1);
		}
		expect(settled).toBe(4);
	});
});
