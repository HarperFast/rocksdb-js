import { register, type Store } from '../src/harness/registry.ts';
import { runSingle } from '../src/harness/run.ts';
import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const store: Store = { name: 'fake', open: () => ({}), close: () => {} };

function recordingContext() {
	const calls: Array<{ async: boolean; inFlightAtStart: number }> = [];
	let inFlight = 0;
	return {
		calls,
		track<T>(promise: Promise<T>): Promise<T> {
			inFlight++;
			return promise.finally(() => inFlight--);
		},
		ctx: {
			bench: (_name: string, options: { async: boolean }, fn: () => unknown) => ({
				async run() {
					calls.push({ async: options.async, inFlightAtStart: inFlight });
					await fn();
				},
			}),
			skip: (): never => {
				throw new Error('skipped');
			},
			task: { file: { filepath: '' } },
		},
	};
}

describe('runSingle', () => {
	let dataDir: string;
	const previous = process.env.ROCKSDB_JS_BENCH_DATA_DIR;

	beforeAll(() => {
		dataDir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-single-'));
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

	it('tells Tinybench a promise-returning bench is async, after its probe has settled', async () => {
		const recorder = recordingContext();
		const entry = register(
			{
				name: 'returns a promise',
				// Deliberately not an async function: Tinybench would probe it and not await.
				bench: () => recorder.track(new Promise((resolve) => setTimeout(resolve, 20))),
			},
			store,
			'single',
			['runSingle']
		);
		await runSingle(recorder.ctx, entry);
		expect(recorder.calls).toEqual([{ async: true, inFlightAtStart: 0 }]);
	});

	it('tells Tinybench a synchronous bench is sync', async () => {
		const recorder = recordingContext();
		const entry = register({ name: 'sync', bench() {} }, store, 'single', ['runSingle']);
		await runSingle(recorder.ctx, entry);
		expect(recorder.calls).toEqual([{ async: false, inFlightAtStart: 0 }]);
	});

	it('does not run setup when the test is aborted while the database opens', async () => {
		const recorder = recordingContext();
		const controller = new AbortController();
		let setupRan = false;
		let closed = false;
		const abortingStore: Store = {
			name: 'aborting',
			open: () => {
				controller.abort(new Error('test cancelled'));
				return {};
			},
			close: () => {
				closed = true;
			},
		};
		const entry = register(
			{
				name: 'aborted during open',
				setup() {
					setupRan = true;
				},
				bench() {},
			},
			abortingStore,
			'single',
			['runSingle']
		);
		await expect(runSingle({ ...recorder.ctx, signal: controller.signal }, entry)).rejects.toThrow(
			'test cancelled'
		);
		expect({ setupRan, closed, calls: recorder.calls }).toEqual({
			setupRan: false,
			closed: true,
			calls: [],
		});
	});

	it('keeps the database directory when close fails', async () => {
		const recorder = recordingContext();
		let opened = '';
		let afterCloseRan = false;
		const failingStore: Store = {
			name: 'close-fails',
			afterClose: () => {
				afterCloseRan = true;
			},
			open: (path: string) => {
				mkdirSync(path, { recursive: true });
				opened = path;
				return {};
			},
			close: () => {
				throw new Error('close failed');
			},
		};
		const entry = register({ name: 'close fails', bench() {} }, failingStore, 'single', [
			'runSingle',
		]);
		await expect(runSingle(recorder.ctx, entry)).rejects.toThrow('close failed');
		expect(existsSync(opened)).toBe(true);
		expect(afterCloseRan).toBe(true);
	});

	it('does not measure once the test is aborted', async () => {
		const recorder = recordingContext();
		const controller = new AbortController();
		const entry = register(
			{
				name: 'aborted during setup',
				setup() {
					controller.abort(new Error('test cancelled'));
				},
				bench() {},
			},
			store,
			'single',
			['runSingle']
		);
		await expect(runSingle({ ...recorder.ctx, signal: controller.signal }, entry)).rejects.toThrow(
			'test cancelled'
		);
		expect(recorder.calls).toEqual([]);
	});
});
