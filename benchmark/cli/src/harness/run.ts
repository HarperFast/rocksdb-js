import { seedRandom } from './data.ts';
import { type BenchmarkContext, type RegisteredBenchmark, WORKER_DATA_KEY } from './registry.ts';
import { createDbPath, loadTarget, removeDbPath } from './target.ts';
import { extname } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Worker } from 'node:worker_threads';

/** A benchmark's own deadline; its Vitest test gets a little longer so this one reports first. */
export const DEFAULT_TIMEOUT_MS: number = 10 * 60_000;
const SINGLE_TIME_MS = 5000;
const FAILURE_TEARDOWN_MS = 10_000;
const WORKER_TIME_MS = 2000;

interface VitestBenchContext {
	bench: (
		name: string,
		options: { async: boolean; beforeEach?: () => unknown },
		fn: () => unknown
	) => { run(options?: object): Promise<unknown> };
	skip: (note?: string) => never;
	task: { file: { filepath: string } };
	/** Vitest aborts it when the test is cancelled (bail, timeout, Ctrl-C). */
	signal?: AbortSignal;
}

export async function skipReason(entry: RegisteredBenchmark): Promise<string | undefined> {
	if (entry.definition.skipIf) {
		return entry.definition.skipIf(await loadTarget());
	}
}

export async function runSingle(
	ctx: VitestBenchContext,
	entry: RegisteredBenchmark
): Promise<void> {
	ctx.signal?.throwIfAborted();
	const { definition, store } = entry;
	seedRandom(entry.id);
	const path = createDbPath();
	let benchCtx: BenchmarkContext | undefined;
	let setupStarted = false;
	let closed = false;
	try {
		benchCtx = { db: await store.open(path, definition.dbOptions) };
		ctx.signal?.throwIfAborted();
		setupStarted = true;
		await definition.setup?.(benchCtx);
		ctx.signal?.throwIfAborted();
		// Tinybench decides whether a task is async by calling it once and not awaiting the result,
		// which would leave that call running into the warmup. Run the probe here and await it.
		const context = benchCtx;
		const beforeEach = definition.beforeEach && (() => definition.beforeEach!(context));
		await beforeEach?.();
		const probe = definition.bench(context);
		const isAsync = typeof (probe as PromiseLike<unknown> | undefined)?.then === 'function';
		if (isAsync) {
			await probe;
		}
		ctx.signal?.throwIfAborted();
		await ctx
			.bench(entry.name, { async: isAsync, beforeEach }, () => definition.bench(context))
			.run({ time: definition.time ?? SINGLE_TIME_MS, throws: true, signal: ctx.signal });
	} finally {
		try {
			if (setupStarted && benchCtx) {
				await definition.teardown?.(benchCtx);
			}
		} finally {
			try {
				try {
					if (benchCtx) {
						await store.close(benchCtx.db);
					}
				} finally {
					await store.afterClose?.();
				}
				closed = true;
			} finally {
				// A database that failed to close may still be open; keep it for inspection.
				if (closed) {
					removeDbPath(path);
				} else {
					console.warn(`Benchmark "${entry.id}" did not close cleanly; keeping ${path}`);
				}
			}
		}
	}
}

type WorkerReply = { done: true } | { error: string };

/**
 * One benchmark worker thread. Each phase (setup on start, then `bench`, then `teardown`) is answered
 * with `done` or `error`; an `error` event or an exit with a phase outstanding rejects that phase
 * rather than resolving it, so a dead worker can never read as a completed iteration.
 */
class BenchmarkWorker {
	readonly #worker: Worker;
	#pending: { resolve: () => void; reject: (error: Error) => void } | undefined;
	#failure: Error | undefined;
	/** Exited or errored: only `terminate()` is left. A failed phase alone leaves it able to tear down. */
	#gone = false;
	/** Shutting down: Tinybench may still be iterating after a failure, and gets no more `bench`. */
	#stopping = false;
	#teardownSent = false;
	#current: Promise<void> = Promise.resolve();
	readonly exited: Promise<number>;

	constructor(entry: RegisteredBenchmark, suiteFile: string, path: string, workerId: number) {
		const entryFile = new URL(
			`./worker-entry${extname(fileURLToPath(import.meta.url))}`,
			import.meta.url
		);
		this.#worker = new Worker(entryFile, {
			workerData: { [WORKER_DATA_KEY]: { id: entry.id, path, suiteFile, workerId } },
		});
		this.exited = new Promise((resolve) => {
			this.#worker.on('exit', (code) => {
				this.#fail(new Error(`Benchmark worker ${workerId} exited with code ${code}`));
				resolve(code);
			});
		});
		this.#worker.on('error', (error: Error) => this.#fail(error));
		this.#worker.on('message', (reply: WorkerReply) => {
			const pending = this.#pending;
			this.#pending = undefined;
			if ('error' in reply) {
				this.#failure ??= new Error(reply.error);
				pending?.reject(this.#failure);
			} else {
				pending?.resolve();
			}
		});
	}

	#fail(error: Error): void {
		this.#gone = true;
		this.#failure ??= error;
		const pending = this.#pending;
		this.#pending = undefined;
		pending?.reject(this.#failure);
	}

	request(message?: 'bench' | 'teardown'): Promise<void> {
		if (this.#gone || (message !== 'teardown' && (this.#failure || this.#stopping))) {
			return Promise.reject(this.#failure ?? new Error('Benchmark worker is shutting down'));
		}
		if (this.#pending) {
			return Promise.reject(new Error('Benchmark worker already has a phase in flight'));
		}
		const reply = new Promise<void>((resolve, reject) => {
			this.#pending = { resolve, reject };
		});
		this.#current = reply.then(
			() => {},
			() => {}
		);
		if (message) {
			this.#teardownSent ||= message === 'teardown';
			this.#worker.postMessage(message);
		}
		return reply;
	}

	/**
	 * Lets the phase in flight finish, then tears down so the worker closes its database and exits.
	 * Never throws; a worker that is gone, or fails teardown, is left to `terminate()`.
	 */
	async shutdownQuietly(): Promise<void> {
		this.#stopping = true;
		await this.#current;
		if (this.#gone) {
			return;
		}
		try {
			if (!this.#teardownSent) {
				await this.request('teardown');
			}
			await this.exited;
		} catch {}
	}

	terminate(): Promise<number> {
		return this.#worker.terminate();
	}
}

/** The data directory is kept for inspection if any worker failed to close cleanly. */
export async function runWorkers(
	ctx: VitestBenchContext,
	entry: RegisteredBenchmark
): Promise<void> {
	ctx.signal?.throwIfAborted();
	const numWorkers = Math.max(entry.definition.numWorkers ?? 1, 1);
	const timeoutMs = entry.definition.timeout ?? DEFAULT_TIMEOUT_MS;
	const path = createDbPath();
	const workers: BenchmarkWorker[] = [];
	// Vitest's test timeout does not cancel this function, so a stalled worker phase would leave
	// every worker, and its database handle, open. Each phase races this deadline instead.
	let timer: NodeJS.Timeout | undefined;
	const deadline = new Promise<never>((_, reject) => {
		timer = setTimeout(
			() => reject(new Error(`Benchmark "${entry.id}" exceeded its ${timeoutMs} ms deadline`)),
			timeoutMs
		);
	});
	deadline.catch(() => {});
	const aborted = new Promise<never>((_, reject) => {
		const { signal } = ctx;
		if (signal?.aborted) {
			reject(signal.reason);
		}
		signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
	});
	aborted.catch(() => {});
	const within = <T>(phase: Promise<T>): Promise<T> => Promise.race([phase, deadline, aborted]);
	let clean = false;
	try {
		const ready: Promise<void>[] = [];
		for (let i = 1; i <= numWorkers; i++) {
			const worker = new BenchmarkWorker(entry, ctx.task.file.filepath, path, i);
			workers.push(worker);
			const started = worker.request();
			// Handled here in case a later worker's constructor throws before Promise.all subscribes.
			started.catch(() => {});
			ready.push(started);
		}
		await within(Promise.all(ready));
		await within(
			ctx
				.bench(entry.name, { async: true }, () =>
					Promise.all(workers.map((worker) => worker.request('bench')))
				)
				.run({ time: entry.definition.time ?? WORKER_TIME_MS, throws: true, signal: ctx.signal })
		);
		await within(Promise.all(workers.map((worker) => worker.request('teardown'))));
		const codes = await within(Promise.all(workers.map((worker) => worker.exited)));
		clean = codes.every((code) => code === 0);
		if (!clean) {
			throw new Error(`Benchmark worker exited with code(s) ${codes.join(', ')} after teardown`);
		}
	} finally {
		clearTimeout(timer);
		if (clean) {
			removeDbPath(path);
		} else {
			// The healthy workers still hold the database open, some with work in flight: let them
			// close it before anything is terminated, within a bound in case one is stalled.
			await Promise.race([
				Promise.allSettled(workers.map((worker) => worker.shutdownQuietly())),
				delay(FAILURE_TEARDOWN_MS, undefined, { ref: false }),
			]);
			await Promise.all(workers.map((worker) => worker.terminate()));
			console.warn(`Benchmark "${entry.id}" did not tear down cleanly; keeping ${path}`);
		}
	}
}
