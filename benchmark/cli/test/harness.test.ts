import { generateTestData, random, seedRandom } from '../src/harness/data.ts';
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
});
