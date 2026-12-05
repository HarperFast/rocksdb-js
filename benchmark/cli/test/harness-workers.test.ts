import { register, type Store } from '../src/harness/registry.ts';
import { runWorkers } from '../src/harness/run.ts';
import { existsSync, mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

// The workers import this file in collect mode and run its definitions; the entries registered
// here only carry the id, name and worker count.
const suiteFile = fileURLToPath(new URL('./fixtures/worker-suite.ts', import.meta.url));
const store: Store = { name: 'fake', open: () => ({}), close: () => {} };

function entry(name: string, numWorkers: number = 2, timeout?: number) {
	return register({ name, numWorkers, timeout, bench() {} }, store, 'worker', ['worker fixture']);
}

function fakeContext(iterations: number = 3, signal?: AbortSignal) {
	return {
		signal,
		bench: (_name: string, _options: { async: boolean }, fn: () => unknown) => ({
			async run() {
				for (let i = 0; i < iterations; i++) {
					await fn();
				}
			},
		}),
		skip: (note?: string): never => {
			throw new Error(`skipped: ${note}`);
		},
		task: { file: { filepath: suiteFile } },
	};
}

describe('runWorkers', () => {
	let dataDir: string;
	const previous = process.env.ROCKSDB_JS_BENCH_DATA_DIR;

	beforeAll(() => {
		dataDir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-workers-'));
		process.env.ROCKSDB_JS_BENCH_DATA_DIR = dataDir;
	});

	afterAll(() => {
		if (previous === undefined) {
			delete process.env.ROCKSDB_JS_BENCH_DATA_DIR;
		} else {
			process.env.ROCKSDB_JS_BENCH_DATA_DIR = previous;
		}
		if (dataDir) {
			rmSync(dataDir, { recursive: true, force: true });
		}
	});

	it('completes and removes the database directory', async () => {
		await runWorkers(fakeContext(), entry('ok'));
		expect(readdirSync(dataDir)).toEqual([]);
	});

	it('fails when a worker setup throws', async () => {
		await expect(runWorkers(fakeContext(), entry('setup throws'))).rejects.toThrow(/setup boom/);
	});

	it('fails when a worker bench throws', async () => {
		await expect(runWorkers(fakeContext(), entry('bench throws'))).rejects.toThrow(/bench boom/);
	});

	it('fails rather than counting an iteration when a worker exits mid-bench', async () => {
		await expect(runWorkers(fakeContext(), entry('bench exits'))).rejects.toThrow(
			/exited with code 3/
		);
	});

	it('fails and keeps the directory when a worker teardown throws', async () => {
		const before = new Set(readdirSync(dataDir));
		await expect(runWorkers(fakeContext(), entry('teardown throws'))).rejects.toThrow(
			/teardown boom/
		);
		const kept = readdirSync(dataDir).filter((name) => !before.has(name));
		expect(kept).toHaveLength(1);
		expect(existsSync(join(dataDir, kept[0]))).toBe(true);
	});

	it('fails when a worker acknowledges teardown and then exits nonzero', async () => {
		await expect(runWorkers(fakeContext(), entry('exits nonzero after teardown'))).rejects.toThrow(
			/exited with code\(s\).*3/
		);
	});

	it('terminates the workers when a phase outlives the benchmark deadline', async () => {
		await expect(runWorkers(fakeContext(), entry('bench never settles', 2, 300))).rejects.toThrow(
			/exceeded its 300 ms deadline/
		);
	});

	it('closes every live worker, the failed one included, when one bench fails', async () => {
		const before = new Set(readdirSync(dataDir));
		await expect(runWorkers(fakeContext(), entry('one bench throws', 3))).rejects.toThrow(
			/one worker failed/
		);
		const [kept] = readdirSync(dataDir).filter((name) => !before.has(name));
		const closed = readdirSync(join(dataDir, kept)).filter((name) => name.startsWith('closed-'));
		expect(closed).toHaveLength(3);
	});

	it('fails when a bench rejects with undefined', async () => {
		await expect(
			runWorkers(fakeContext(), entry('bench rejects with undefined'))
		).rejects.toThrow();
	});

	it('starts no workers when the test is already aborted', async () => {
		const controller = new AbortController();
		controller.abort(new Error('test cancelled'));
		const before = readdirSync(dataDir);
		await expect(
			runWorkers(fakeContext(3, controller.signal), entry('already aborted', 2))
		).rejects.toThrow('test cancelled');
		expect(readdirSync(dataDir)).toEqual(before);
	});

	it('stops when Vitest aborts the test', async () => {
		const controller = new AbortController();
		const run = runWorkers(
			fakeContext(3, controller.signal),
			entry('bench never settles (aborted)', 2)
		);
		setTimeout(() => controller.abort(new Error('test cancelled')), 200);
		await expect(run).rejects.toThrow('test cancelled');
	});
});
