import type { RocksDatabase, RocksDatabaseOptions } from '../../../../src/index.ts';
import {
	type BenchmarkContext,
	type BenchmarkDefinition,
	collectMode,
	currentDescribePath,
	register,
	type RegisteredBenchmark,
	type Store,
	withDescribePath,
} from './registry.ts';
import { runSingle, runWorkers, skipReason } from './run.ts';
import { availableFeatures, rocksdbStore } from './target.ts';
import { setImmediate as rest } from 'node:timers/promises';

export {
	generateRandomKeys,
	generateSequentialKeys,
	generateTestData,
	random,
	randomString,
} from './data.ts';
export type { BenchmarkContext, BenchmarkDefinition, BenchmarkMode, Store } from './registry.ts';
export { loadTarget, rocksdbStore } from './target.ts';

const DEFAULT_TIMEOUT_MS = 10 * 60_000;

const vitest = collectMode ? undefined : await import('vitest');

export function describe(name: string, fn: () => void): void {
	const path = [...currentDescribePath(), name];
	if (vitest) {
		vitest.describe(name, () => withDescribePath(path, fn));
	} else {
		withDescribePath(path, fn);
	}
}

function unmetFeatures(entry: RegisteredBenchmark): string[] {
	const features = availableFeatures();
	return features ? entry.requires.filter((feature) => !features.has(feature)) : [];
}

export function defineBenchmark(
	definition: BenchmarkDefinition,
	store: Store,
	kind: RegisteredBenchmark['kind']
): void {
	const entry = register(definition, store, kind);
	if (!vitest) {
		return;
	}
	if (process.env.BENCHMARK_MODE === 'essential' && entry.mode !== 'essential') {
		// Registered rather than omitted: Vitest fails a describe left with no tests.
		vitest.test.skip(entry.name, () => {});
		return;
	}
	vitest.test(
		entry.name,
		{ timeout: definition.timeout ?? DEFAULT_TIMEOUT_MS },
		async (ctx: any) => {
			const missing = unmetFeatures(entry);
			if (missing.length > 0) {
				ctx.skip(`feature-missing:${missing.join(',')}`);
			}
			const reason = await skipReason(entry);
			if (reason) {
				ctx.skip(reason);
			}
			await (kind === 'worker' ? runWorkers(ctx, entry) : runSingle(ctx, entry));
		}
	);
}

/** A rocksdb-js benchmark measured on the Vitest thread against its own database. */
export function benchmark(
	definition: BenchmarkDefinition<RocksDatabase, RocksDatabaseOptions>
): void {
	defineBenchmark(definition, rocksdbStore, 'single');
}

/** A rocksdb-js benchmark whose `setup`/`bench`/`teardown` run in `numWorkers` worker threads. */
export function workerBenchmark(
	definition: BenchmarkDefinition<RocksDatabase, RocksDatabaseOptions>
): void {
	defineBenchmark(definition, rocksdbStore, 'worker');
}

export interface ConcurrencyOptions {
	concurrencyMaximum?: number;
	restEachTurn?: boolean;
}

/**
 * Lets up to `concurrencyMaximum` invocations of `bench` overlap: each call waits only for the
 * call that last used its slot. Teardown waits for every outstanding invocation. Windows runs them
 * one at a time.
 */
export function concurrent<DB, Options>(
	definition: BenchmarkDefinition<DB, Options> & ConcurrencyOptions
): BenchmarkDefinition<DB, Options> {
	const concurrencyMaximum = definition.concurrencyMaximum ?? 8;
	const restEachTurn = definition.restEachTurn ?? true;
	const inFlight: unknown[] = Array(concurrencyMaximum);
	let index = 0;
	return {
		...definition,
		async bench(ctx: BenchmarkContext<DB>) {
			await inFlight[index];
			inFlight[index] = definition.bench(ctx);
			if (process.platform === 'win32') {
				return inFlight[index];
			}
			index = (index + 1) % concurrencyMaximum;
			if (restEachTurn) {
				await rest();
			}
		},
		async teardown(ctx: BenchmarkContext<DB>) {
			await Promise.all(inFlight);
			await definition.teardown?.(ctx);
		},
	};
}
