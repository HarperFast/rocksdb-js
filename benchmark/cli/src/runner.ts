import type { RawResult, RawRun } from './result.ts';
import { measurementVersions } from './versions.ts';
import { writeFileSync } from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';

/**
 * Child-process entry: runs the published suites against `ROCKSDB_JS_BENCH_TARGET` and writes one
 * `RawResult` per test to `ROCKSDB_JS_BENCH_RAW_OUT`. The parent enforces the deadline, because a
 * stuck synchronous native call cannot be interrupted from inside this process.
 */
const rawOut = process.env.ROCKSDB_JS_BENCH_RAW_OUT;
if (!rawOut || !process.env.ROCKSDB_JS_BENCH_TARGET) {
	throw new Error('runner requires ROCKSDB_JS_BENCH_TARGET and ROCKSDB_JS_BENCH_RAW_OUT');
}

class CollectingReporter {
	readonly results: RawResult[] = [];

	onTestCaseResult(testCase: any): void {
		const result = testCase.result();
		const raw: RawResult = { id: testCase.fullName, state: result.state };
		if (result.state === 'skipped' && result.note) {
			raw.note = result.note;
		}
		if (result.errors?.length) {
			raw.errors = result.errors.map((error: any) => error.message ?? String(error));
		}
		const task = testCase.task.benchmarks?.[0]?.tasks?.[0];
		if (task) {
			raw.latency = task.latency;
			raw.throughput = task.throughput;
		}
		this.results.push(raw);
	}
}

const target = await import(pathToFileURL(process.env.ROCKSDB_JS_BENCH_TARGET).href);
const { startVitest } = await import('vitest/node');
const reporter = new CollectingReporter();
// The package root, which holds dist/suites; it never contains a Vitest config.
const root = fileURLToPath(new URL('../../', import.meta.url));
const ctx = await startVitest([], {
	root,
	config: false,
	run: true,
	watch: false,
	benchmarkOnly: true,
	include: [],
	// Vitest's default exclude skips node_modules, which is where an installed CLI's suites live.
	exclude: [],
	benchmark: { include: ['dist/suites/**/*.bench.mjs'], exclude: [] },
	experimental: { viteModuleRunner: false },
	fileParallelism: false,
	// Not forks: Vitest 5's forks pool needs the workspace's patch to start under Bun, and a
	// published package does not carry it.
	pool: 'threads',
	reporters: [reporter, 'verbose'],
} as any);
await ctx?.close();
const run: RawRun = {
	runtime: process.versions.bun
		? { name: 'bun', version: process.versions.bun }
		: { name: 'node', version: process.versions.node },
	versions: { rocksdbJs: target.versions?.['rocksdb-js'], rocksdb: target.versions?.rocksdb },
	measurement: measurementVersions(import.meta.url),
	results: reporter.results,
};
writeFileSync(rawOut, JSON.stringify(run));
