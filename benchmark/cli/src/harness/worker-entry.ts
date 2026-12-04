import { seedRandom } from './data.ts';
import { type BenchmarkContext, findBenchmark, WORKER_DATA_KEY } from './registry.ts';
import { pathToFileURL } from 'node:url';
import { parentPort, workerData } from 'node:worker_threads';

const { id, path, suiteFile, workerId } = workerData[WORKER_DATA_KEY] as {
	id: string;
	path: string;
	suiteFile: string;
	workerId: number;
};
const port = parentPort!;

function reply(error?: unknown): void {
	port.postMessage(
		error === undefined
			? { done: true }
			: { error: error instanceof Error ? (error.stack ?? error.message) : String(error) }
	);
}

let ctx: BenchmarkContext | undefined;
try {
	// The suite registers its benchmarks in collect mode, so this finds the same definition the
	// Vitest thread is measuring.
	await import(pathToFileURL(suiteFile).href);
	const { definition, store } = findBenchmark(id);
	seedRandom(`${id}#${workerId}`);
	ctx = { db: await store.open(path, definition.dbOptions) };
	await definition.setup?.(ctx);

	port.on('message', async (message: 'bench' | 'teardown') => {
		if (message === 'bench') {
			try {
				await definition.bench(ctx!);
				reply();
			} catch (error) {
				reply(error);
			}
			return;
		}
		try {
			await definition.teardown?.(ctx!);
		} catch (error) {
			reply(error);
			process.exit(1);
		}
		try {
			await store.close(ctx!.db);
		} catch (error) {
			reply(error);
			process.exit(1);
		}
		reply();
		port.close();
	});
	reply();
} catch (error) {
	reply(error);
	process.exit(1);
}
