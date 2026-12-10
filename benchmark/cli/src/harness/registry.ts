import { workerData } from 'node:worker_threads';

export type BenchmarkMode = 'essential' | 'full';

export interface BenchmarkContext<DB = any> extends Record<string, any> {
	db: DB;
}

/** How a benchmark opens and closes its database: rocksdb-js here, LMDB in `benchmark/local`. */
export interface Store<DB = any, Options = any> {
	name: string;
	open(path: string, options: Options | undefined): DB | Promise<DB>;
	close(db: DB): void | Promise<void>;
	/** Process-wide cleanup on the Vitest thread after a single-thread benchmark; never run in a worker. */
	afterClose?(): void | Promise<void>;
}

export interface BenchmarkDefinition<DB = any, Options = any> {
	/** Defaults to the store name. */
	name?: string;
	mode?: BenchmarkMode;
	/** Feature names from `features.ts`; a release without one skips the benchmark. */
	requires?: string[];
	dbOptions?: Options;
	/** Returns a skip reason when the loaded library cannot run this benchmark (e.g. a build without a compression algorithm). */
	skipIf?(target: any): string | undefined;
	setup?(ctx: BenchmarkContext<DB>): void | Promise<void>;
	/**
	 * Runs before every call to `bench`, outside the measured time; use it to restore state that
	 * `bench` consumes, such as the records a remove deletes. Single-thread benchmarks only.
	 */
	beforeEach?(ctx: BenchmarkContext<DB>): void | Promise<void>;
	bench(ctx: BenchmarkContext<DB>): unknown;
	teardown?(ctx: BenchmarkContext<DB>): void | Promise<void>;
	/** Per-test deadline in milliseconds. */
	timeout?: number;
	/** Tinybench measurement time in milliseconds. */
	time?: number;
	/** Worker benchmarks only. */
	numWorkers?: number;
}

export interface RegisteredBenchmark {
	id: string;
	name: string;
	mode: BenchmarkMode;
	requires: string[];
	kind: 'single' | 'worker';
	store: Store;
	definition: BenchmarkDefinition;
}

export const WORKER_DATA_KEY = 'rocksdbJsBench';

/**
 * Collect mode registers benchmarks without importing Vitest or the library: worker threads use it
 * to find the benchmark they run, and the manifest generator uses it to enumerate a suite.
 */
export const collectMode: boolean =
	Boolean(workerData?.[WORKER_DATA_KEY]) || process.env.ROCKSDB_JS_BENCH_COLLECT === '1';

const registry = new Map<string, RegisteredBenchmark>();
const describePath: string[] = [];

export function benchmarkId(path: readonly string[], name: string): string {
	return [...path, name].join(' > ');
}

export function currentDescribePath(): string[] {
	return [...describePath];
}

/** Runs `fn` with the describe path set to `path`; Vitest may call describe callbacks after the enclosing ones return. */
export function withDescribePath(path: readonly string[], fn: () => void): void {
	const saved = describePath.splice(0, describePath.length, ...path);
	try {
		fn();
	} finally {
		describePath.splice(0, describePath.length, ...saved);
	}
}

export function register(
	definition: BenchmarkDefinition,
	store: Store,
	kind: RegisteredBenchmark['kind'],
	path: readonly string[] = describePath
): RegisteredBenchmark {
	const { numWorkers } = definition;
	if (numWorkers !== undefined && (!Number.isInteger(numWorkers) || numWorkers < 1)) {
		throw new Error(`numWorkers must be a positive integer; received ${numWorkers}`);
	}
	if (kind === 'worker' && definition.beforeEach) {
		throw new Error('beforeEach is only supported by single-thread benchmarks');
	}
	const name = definition.name ?? store.name;
	const id = benchmarkId(path, name);
	if (registry.has(id)) {
		throw new Error(`Duplicate benchmark id: ${id}`);
	}
	const entry: RegisteredBenchmark = {
		id,
		name,
		mode: definition.mode ?? 'full',
		requires: definition.requires ?? [],
		kind,
		store,
		definition,
	};
	registry.set(id, entry);
	return entry;
}

export function registeredBenchmarks(): RegisteredBenchmark[] {
	return [...registry.values()];
}

export function findBenchmark(id: string): RegisteredBenchmark {
	const entry = registry.get(id);
	if (!entry) {
		throw new Error(`Unknown benchmark: ${id}`);
	}
	return entry;
}
